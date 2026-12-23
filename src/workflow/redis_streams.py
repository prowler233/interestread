"""Durable candidate state and the two Redis Streams used by Workflow.

All keys include the same Redis Cluster hash tag. Stream entries carry only a
candidate signature; the complete article and result live in the candidate hash.
"""
from __future__ import annotations

import json
import logging
import asyncio
from hashlib import sha256
from typing import Any
from uuid import UUID

from redis.asyncio import Redis

from src.tasks.settings import QueueSettings

logger = logging.getLogger(__name__)

FILTER_GROUP = "interestread_filter_v1"
STORE_GROUP = "interestread_store_v1"


INIT_LUA = r"""
local function keytype(k)
  local t = redis.call('TYPE', k)
  if type(t) == 'table' then return t.ok end
  return t
end
if keytype(KEYS[1]) ~= 'none' and keytype(KEYS[1]) ~= 'hash' then return redis.error_reply('WRONGTYPE meta') end
for i = 2, 3 do
  if keytype(KEYS[i]) ~= 'none' and keytype(KEYS[i]) ~= 'stream' then return redis.error_reply('WRONGTYPE workflow stream') end
end
for i = 4, 8 do
  if keytype(KEYS[i]) ~= 'none' and keytype(KEYS[i]) ~= 'hash' then return redis.error_reply('WRONGTYPE workflow state') end
end
local old = tonumber(redis.call('HGET', KEYS[1], 'version') or '-1')
local version = tonumber(ARGV[1])
if old > version then return {'stale', tostring(old)} end
local collected = tonumber(redis.call('HGET', KEYS[1], 'collected') or '0')
local pages_started = redis.call('HGET', KEYS[1], 'pages_started') == '1'
local candidate_payload_lost = false
if keytype(KEYS[4]) == 'hash' then
  local fields = redis.call('HGETALL', KEYS[4])
  for i = 1, #fields, 2 do
    if string.sub(fields[i], 1, 5) ~= 'item:' then
      local ok, record = pcall(cjson.decode, fields[i + 1])
      if not ok or (not record.item and not redis.call('HGET', KEYS[4], 'item:' .. fields[i])) then
        candidate_payload_lost = true
        break
      end
    end
  end
end
local function has_group(stream, name)
  if keytype(stream) ~= 'stream' then return false end
  local groups = redis.call('XINFO', 'GROUPS', stream)
  for _, group in ipairs(groups) do
    for i = 1, #group, 2 do
      if group[i] == 'name' and group[i + 1] == name then return true end
    end
  end
  return false
end
local critical = false
if old < 0 then
  critical = ARGV[4] == '1'
  for i = 2, 8 do if redis.call('EXISTS', KEYS[i]) == 1 then critical = true end end
elseif candidate_payload_lost or ((collected > 0 or tonumber(redis.call('HGET', KEYS[1], 'pending_filter') or '0') > 0 or
        tonumber(redis.call('HGET', KEYS[1], 'pending_store') or '0') > 0) and
       keytype(KEYS[4]) == 'none') then
  critical = true
elseif collected > 0 and keytype(KEYS[5]) == 'none' then
  critical = true
elseif pages_started and (keytype(KEYS[7]) == 'none' or keytype(KEYS[8]) == 'none') then
  critical = true
end
if critical then
  for i = 2, 8 do redis.call('DEL', KEYS[i]) end
  redis.call('HSET', KEYS[1], 'collected', 0, 'pending_filter', 0, 'pending_store', 0,
    'filtered', 0, 'stored', 0, 'duplicate_urls', 0, 'pages_started', 0,
    'db_seeded', 0, 'data_loss_risk', 1, 'recovery_mode', 'critical_loss')
elseif old < 0 then
  redis.call('HSET', KEYS[1], 'recovery_mode', 'first_execution', 'data_loss_risk', 0)
elseif not has_group(KEYS[2], 'interestread_filter_v1') or
       not has_group(KEYS[3], 'interestread_store_v1') then
  redis.call('HSET', KEYS[1], 'recovery_mode', 'stream_only_loss')
else
  redis.call('HSET', KEYS[1], 'recovery_mode', 'normal_resume')
end
redis.call('HSET', KEYS[1], 'version', version, 'max_items', ARGV[2],
  'tag_quotas', ARGV[3], 'finalizing', '0', 'status', 'running')
if redis.call('HGET', KEYS[1], 'last_progress_ms') == false then
  local t = redis.call('TIME')
  redis.call('HSET', KEYS[1], 'last_progress_ms', tostring(t[1] * 1000 + math.floor(t[2] / 1000)))
end
return {redis.call('HGET', KEYS[1], 'recovery_mode'), tostring(old)}
"""


OFFER_LUA = r"""
local function keytype(k)
  local t = redis.call('TYPE', k)
  if type(t) == 'table' then return t.ok end
  return t
end
for i, expected in ipairs({'hash','hash','hash','stream'}) do
  local actual = keytype(KEYS[i])
  if actual ~= 'none' and actual ~= expected then return redis.error_reply('WRONGTYPE candidate offer') end
end
if tonumber(redis.call('HGET', KEYS[1], 'version') or '-1') ~= tonumber(ARGV[1]) then return {'stale'} end
local status = redis.call('HGET', KEYS[1], 'status') or 'running'
if status ~= 'running' and status ~= 'pausing' then return {'closed'} end
if redis.call('HGET', KEYS[1], 'finalizing') == '1' then return {'finalizing'} end
local old = redis.call('HGET', KEYS[2], ARGV[2])
local duplicate_url = redis.call('HEXISTS', KEYS[3], ARGV[5]) == 1
if old then
  local record = cjson.decode(old)
  local incoming = cjson.decode(ARGV[3])
  if duplicate_url and tonumber(incoming.index) ~= tonumber(record.index) then
    record.duplicate_indices = record.duplicate_indices or {}
    local event = tostring(incoming.index)
    if not record.duplicate_indices[event] then
      record.duplicate_indices[event] = true
      redis.call('HINCRBY', KEYS[1], 'duplicate_urls', 1)
    end
    record.duplicate_url = true
    redis.call('HSET', KEYS[2], ARGV[2], cjson.encode(record))
  end
  return {'already_exists', record.state or '', cjson.encode(record)}
end
local record = cjson.decode(ARGV[3])
record.state = 'pending_filter'
record.version = tonumber(ARGV[1])
local stream_id = redis.call('XADD', KEYS[4], '*', 'candidate', ARGV[2])
record.stream1_id = stream_id
record.duplicate_url = duplicate_url
if duplicate_url then
  record.duplicate_indices = {[tostring(record.index)] = true}
end
redis.call('HSET', KEYS[2], ARGV[2], cjson.encode(record))
-- Keep the original JSON text for item arrays: Redis cjson encodes empty tables as {}.
redis.call('HSET', KEYS[2], 'item:' .. ARGV[2], ARGV[4])
redis.call('HSET', KEYS[3], ARGV[5], ARGV[2])
redis.call('HINCRBY', KEYS[1], 'collected', 1)
redis.call('HINCRBY', KEYS[1], 'pending_filter', 1)
if duplicate_url then redis.call('HINCRBY', KEYS[1], 'duplicate_urls', 1) end
return {'inserted', stream_id, cjson.encode(record)}
"""


PAGE_LUA = r"""
local function keytype(k)
  local t = redis.call('TYPE', k)
  if type(t) == 'table' then return t.ok end
  return t
end
for i, expected in ipairs({'hash','hash','hash','hash'}) do
  local actual = keytype(KEYS[i])
  if actual ~= 'none' and actual ~= expected then return redis.error_reply('WRONGTYPE page state') end
end
if tonumber(redis.call('HGET', KEYS[1], 'version') or '-1') ~= tonumber(ARGV[2]) then return {'stale'} end
local status = redis.call('HGET', KEYS[1], 'status') or 'running'
if status ~= 'running' and status ~= 'pausing' then return {'closed'} end
local mode, page_key = ARGV[1], ARGV[3]
if mode == 'save' then
  -- Save raw results before exposing any candidate to downstream processing.
  redis.call('HSET', KEYS[2], page_key, ARGV[4])
  redis.call('HSET', KEYS[3], 'active:' .. ARGV[5], page_key)
  redis.call('HSET', KEYS[1], 'pages_started', '1')
  return {'saved'}
end
if mode ~= 'advance' then return {'invalid_mode'} end
local cursor_key = 'round:' .. ARGV[5]
local current = tonumber(redis.call('HGET', KEYS[3], cursor_key) or '0')
local expected_page = tonumber(ARGV[6])
if current ~= expected_page then return {'cas_mismatch', tostring(current)} end
if not redis.call('HGET', KEYS[2], page_key) then return {'page_missing'} end
local signatures = cjson.decode(ARGV[10])
for _, signature in ipairs(signatures) do
  local raw = redis.call('HGET', KEYS[4], signature)
  if not raw then return {'candidate_missing', signature} end
  if not redis.call('HGET', KEYS[4], 'item:' .. signature) then return {'candidate_item_missing', signature} end
  local record = cjson.decode(raw)
  if record.state ~= 'pending_filter' and record.state ~= 'pending_store' and
     record.state ~= 'excluded' and record.state ~= 'stored' then
    return {'candidate_state_invalid', signature}
  end
end
local keyword_count = tonumber(ARGV[8])
local index = tonumber(ARGV[7])
redis.call('HSET', KEYS[3], cursor_key, expected_page + 1,
  'cursor:' .. ARGV[9], tostring((index + 1) % keyword_count))
if ARGV[11] == '1' then redis.call('HSET', KEYS[3], 'exhausted:' .. ARGV[5], '1') end
local snapshot = cjson.decode(ARGV[12])
local current = cjson.decode(redis.call('HGET', KEYS[3], 'state') or '{"sources":{}}')
current.sources = current.sources or {}
local incoming_sources = snapshot.sources or {}
if incoming_sources[ARGV[13]] then current.sources[ARGV[13]] = incoming_sources[ARGV[13]] end
redis.call('HSET', KEYS[3], 'state', cjson.encode(current))
redis.call('HDEL', KEYS[3], 'active:' .. ARGV[5])
return {'advanced', tostring(expected_page + 1)}
"""


FILTER_LUA = r"""
local function keytype(k)
  local t = redis.call('TYPE', k)
  if type(t) == 'table' then return t.ok end
  return t
end
for i, expected in ipairs({'hash','hash','hash','stream','stream'}) do
  local actual = keytype(KEYS[i])
  if actual ~= 'none' and actual ~= expected then return redis.error_reply('WRONGTYPE filter transition') end
end
local function has_group(stream, name)
  for _, group in ipairs(redis.call('XINFO', 'GROUPS', stream)) do
    for pos = 1, #group, 2 do
      if group[pos] == 'name' and group[pos + 1] == name then return true end
    end
  end
  return false
end
if not has_group(KEYS[4], ARGV[6]) or not has_group(KEYS[5], ARGV[8]) then
  return redis.error_reply('NOGROUP workflow consumer group missing')
end
if tonumber(redis.call('HGET', KEYS[1], 'version') or '-1') ~= tonumber(ARGV[1]) then return {'stale'} end
local run_status = redis.call('HGET', KEYS[1], 'status') or 'running'
if run_status ~= 'running' and run_status ~= 'pausing' then return {'closed'} end
local raw = redis.call('HGET', KEYS[2], ARGV[2])
if not raw then return {'missing'} end
local record = cjson.decode(raw)
if record.state ~= 'pending_filter' then
  redis.call('XACK', KEYS[4], ARGV[6], ARGV[7])
  return {'already_finished', record.state, record.filter_result or '{}'}
end
local outcome = cjson.decode(ARGV[3])
local accepted = {}
if outcome.status == 'kept' then
  local identity_key = 'article:' .. ARGV[4]
  local old_tags = cjson.decode(redis.call('HGET', KEYS[3], identity_key) or '[]')
  local have = {}
  for _, tag in ipairs(old_tags) do have[tag] = true end
  local max_items = tonumber(redis.call('HGET', KEYS[1], 'max_items') or '0')
  local task_count = tonumber(redis.call('HGET', KEYS[3], 'task') or '0')
  if #old_tags > 0 or max_items == 0 or task_count < max_items then
    local quotas = cjson.decode(redis.call('HGET', KEYS[1], 'tag_quotas') or '{}')
    local input_tags = cjson.decode(ARGV[5])
    for _, tag in ipairs(input_tags) do
      local cap = quotas[tag]
      local count = tonumber(redis.call('HGET', KEYS[3], 'tag:' .. tag) or '0')
      if have[tag] or cap == nil or count < tonumber(cap) then
        if not have[tag] then
          redis.call('HINCRBY', KEYS[3], 'tag:' .. tag, 1)
          table.insert(old_tags, tag)
          have[tag] = true
        end
        table.insert(accepted, tag)
      end
    end
    if #accepted > 0 then
      if #cjson.decode(redis.call('HGET', KEYS[3], identity_key) or '[]') == 0 then
        redis.call('HINCRBY', KEYS[3], 'task', 1)
      end
      redis.call('HSET', KEYS[3], identity_key, cjson.encode(old_tags))
    end
  end
  outcome.tags = accepted
  if #accepted == 0 then
    outcome.tags = cjson.decode('[]')
    outcome.status = 'excluded'
    outcome.reason = '小标题或任务收录配额已满'
  end
end
record.filter_result = string.gsub(cjson.encode(outcome), '"tags":{}', '"tags":[]')
record.article_identity = ARGV[4]
if outcome.status == 'kept' and #accepted > 0 then
  record.state = 'pending_store'
  local store_id = redis.call('XADD', KEYS[5], '*', 'candidate', ARGV[2])
  record.stream2_id = store_id
  redis.call('HINCRBY', KEYS[1], 'pending_store', 1)
else
  record.state = 'excluded'
end
redis.call('HSET', KEYS[2], ARGV[2], cjson.encode(record))
redis.call('HINCRBY', KEYS[1], 'filtered', 1)
redis.call('HINCRBY', KEYS[1], 'pending_filter', -1)
local t = redis.call('TIME')
redis.call('HSET', KEYS[1], 'last_progress_ms', tostring(t[1] * 1000 + math.floor(t[2] / 1000)))
redis.call('XACK', KEYS[4], ARGV[6], ARGV[7])
return {record.state, record.filter_result, record.stream2_id or ''}
"""


STORE_LUA = r"""
local function keytype(k)
  local t = redis.call('TYPE', k)
  if type(t) == 'table' then return t.ok end
  return t
end
for i, expected in ipairs({'hash','hash','stream'}) do
  local actual = keytype(KEYS[i])
  if actual ~= 'none' and actual ~= expected then return redis.error_reply('WRONGTYPE store transition') end
end
local found = false
for _, group in ipairs(redis.call('XINFO', 'GROUPS', KEYS[3])) do
  for pos = 1, #group, 2 do
    if group[pos] == 'name' and group[pos + 1] == ARGV[3] then found = true end
  end
end
if not found then return redis.error_reply('NOGROUP workflow store group missing') end
if tonumber(redis.call('HGET', KEYS[1], 'version') or '-1') ~= tonumber(ARGV[1]) then return {'stale'} end
local run_status = redis.call('HGET', KEYS[1], 'status') or 'running'
if run_status ~= 'running' and run_status ~= 'pausing' then return {'closed'} end
local raw = redis.call('HGET', KEYS[2], ARGV[2])
if not raw then return {'missing'} end
local record = cjson.decode(raw)
if record.state == 'pending_store' then
  record.state = 'stored'
  redis.call('HSET', KEYS[2], ARGV[2], cjson.encode(record))
  redis.call('HINCRBY', KEYS[1], 'stored', 1)
  redis.call('HINCRBY', KEYS[1], 'pending_store', -1)
  local t = redis.call('TIME')
  redis.call('HSET', KEYS[1], 'last_progress_ms', tostring(t[1] * 1000 + math.floor(t[2] / 1000)))
elseif record.state ~= 'stored' then
  return {'invalid_state', record.state}
end
redis.call('XACK', KEYS[3], ARGV[3], ARGV[4])
return {'stored'}
"""


DEMOTE_UNPROVEN_LUA = r"""
if tonumber(redis.call('HGET', KEYS[1], 'version') or '-1') ~= tonumber(ARGV[1]) then return {'stale'} end
if redis.call('HGET', KEYS[1], 'status') ~= 'running' then return {'closed'} end
local raw = redis.call('HGET', KEYS[2], ARGV[2])
if not raw then return {'missing'} end
local record = cjson.decode(raw)
if record.state ~= 'stored' then return {record.state or 'invalid', record.stream2_id or ''} end
record.state = 'pending_store'
local id = redis.call('XADD', KEYS[3], '*', 'candidate', ARGV[2])
record.stream2_id = id
redis.call('HSET', KEYS[2], ARGV[2], cjson.encode(record))
redis.call('HINCRBY', KEYS[1], 'stored', -1)
redis.call('HINCRBY', KEYS[1], 'pending_store', 1)
return {'pending_store', id}
"""


COMPENSATE_LUA = r"""
local function keytype(k)
  local t = redis.call('TYPE', k)
  if type(t) == 'table' then return t.ok end
  return t
end
if keytype(KEYS[1]) ~= 'hash' or keytype(KEYS[2]) ~= 'hash' then
  return redis.error_reply('WRONGTYPE workflow compensation')
end
local stream_type = keytype(KEYS[3])
if stream_type ~= 'none' and stream_type ~= 'stream' then
  return redis.error_reply('WRONGTYPE workflow compensation stream')
end
if tonumber(redis.call('HGET', KEYS[1], 'version') or '-1') ~= tonumber(ARGV[1]) then return {'stale'} end
local raw = redis.call('HGET', KEYS[2], ARGV[2])
if not raw then return {'missing'} end
local record = cjson.decode(raw)
if record.state ~= ARGV[3] then return {'not_pending', record.state} end
local field = ARGV[4] == 'filter' and 'stream1_id' or 'stream2_id'
if ARGV[5] ~= '' and record[field] ~= ARGV[5] then return {'changed'} end
local id = redis.call('XADD', KEYS[3], '*', 'candidate', ARGV[2])
record[field] = id
redis.call('HSET', KEYS[2], ARGV[2], cjson.encode(record))
return {'requeued', id}
"""


RECOUNT_LUA = r"""
if tonumber(redis.call('HGET', KEYS[1], 'version') or '-1') ~= tonumber(ARGV[1]) then return {'stale'} end
local pending_filter, pending_store, filtered, stored = 0, 0, 0, 0
local fields = redis.call('HGETALL', KEYS[2])
for i = 1, #fields, 2 do
  if string.sub(fields[i], 1, 5) ~= 'item:' then
    local record = cjson.decode(fields[i + 1])
    if record.state == 'pending_filter' then pending_filter = pending_filter + 1
    else filtered = filtered + 1 end
    if record.state == 'pending_store' then pending_store = pending_store + 1 end
    if record.state == 'stored' then stored = stored + 1 end
  end
end
redis.call('HSET', KEYS[1], 'pending_filter', pending_filter,
  'pending_store', pending_store, 'filtered', filtered, 'stored', stored)
return {tostring(pending_filter), tostring(pending_store)}
"""


SEED_LUA = r"""
if tonumber(redis.call('HGET', KEYS[1], 'version') or '-1') ~= tonumber(ARGV[1]) then return {'stale'} end
redis.call('DEL', KEYS[2])
local rows = cjson.decode(ARGV[2])
local articles = {}
local task = 0
for identity, tags in pairs(rows) do
  articles[identity] = {}
  for _, tag in ipairs(tags) do articles[identity][tag] = true end
end
local fields = redis.call('HGETALL', KEYS[3])
for i = 1, #fields, 2 do
  if string.sub(fields[i], 1, 5) ~= 'item:' then
    local record = cjson.decode(fields[i + 1])
    if record.state == 'pending_store' and record.article_identity then
      articles[record.article_identity] = articles[record.article_identity] or {}
      local outcome = cjson.decode(record.filter_result or '{}')
      for _, tag in ipairs(outcome.tags or {}) do articles[record.article_identity][tag] = true end
    end
  end
end
for identity, tag_map in pairs(articles) do
  local tags = {}
  for tag, _ in pairs(tag_map) do tags[#tags + 1] = tag end
  table.sort(tags)
  if #tags > 0 then task = task + 1 end
  for _, tag in ipairs(tags) do redis.call('HINCRBY', KEYS[2], 'tag:' .. tag, 1) end
  redis.call('HSET', KEYS[2], 'article:' .. identity, cjson.encode(tags))
end
redis.call('HSET', KEYS[2], 'task', task, 'db_seeded', '1')
return {'seeded', tostring(task)}
"""


FINALIZE_LUA = r"""
if tonumber(redis.call('HGET', KEYS[1], 'version') or '-1') ~= tonumber(ARGV[1]) then return {'stale'} end
local candidates = redis.call('HVALS', KEYS[2])
local fields = redis.call('HGETALL', KEYS[2])
for i = 1, #fields, 2 do
  if string.sub(fields[i], 1, 5) ~= 'item:' then
    local record = cjson.decode(fields[i + 1])
    if record.state == 'pending_filter' or record.state == 'pending_store' then
      return {'pending', record.state}
    end
  end
end
for i = 3, 4 do
  local required_group = ARGV[i - 1]
  local found_group = false
  for _, group in ipairs(redis.call('XINFO', 'GROUPS', KEYS[i])) do
    for pos = 1, #group, 2 do
      if group[pos] == 'name' and group[pos + 1] == required_group then found_group = true end
    end
  end
  if not found_group then return {'missing_group', required_group} end
  local pending = redis.call('XPENDING', KEYS[i], ARGV[i - 1])
  if tonumber(pending[1]) > 0 then return {'pending_stream', tostring(pending[1])} end
  local groups = redis.call('XINFO', 'GROUPS', KEYS[i])
  for _, group in ipairs(groups) do
    local value = nil
    for pos = 1, #group, 2 do if group[pos] == 'name' then value = group[pos + 1] end end
    if value == ARGV[i - 1] then
      local delivered = '0-0'
      for pos = 1, #group, 2 do if group[pos] == 'last-delivered-id' then delivered = group[pos + 1] end end
      local unread = redis.call('XRANGE', KEYS[i], delivered, '+', 'COUNT', 2)
      if #unread > 0 and unread[1][1] == delivered then table.remove(unread, 1) end
      if #unread > 0 then return {'unread_stream'} end
    end
  end
end
redis.call('HSET', KEYS[1], 'finalizing', '1', 'status', 'finalizing')
return {'ready'}
"""


FENCE_LUA = r"""
local t = redis.call('TYPE', KEYS[1])
local kind = type(t) == 'table' and t.ok or t
if kind ~= 'none' and kind ~= 'hash' then return redis.error_reply('WRONGTYPE workflow meta') end
local current = tonumber(redis.call('HGET', KEYS[1], 'version') or '-1')
local version = tonumber(ARGV[1])
if current > version then return {'stale'} end
local finalizing = ARGV[2] == 'pausing' and '0' or '1'
redis.call('HSET', KEYS[1], 'version', version, 'status', ARGV[2], 'finalizing', finalizing)
return {'fenced'}
"""


MIGRATE_LUA = r"""
if tonumber(redis.call('HGET', KEYS[1], 'version') or '-1') ~= tonumber(ARGV[1]) then return {'stale'} end
for i = 2, #ARGV, 4 do
  redis.call('HSET', KEYS[2], ARGV[i], ARGV[i + 1])
  redis.call('HSET', KEYS[2], ARGV[i + 2], ARGV[i + 3])
end
return {'migrated'}
"""


READGROUP_LUA = r"""
if tonumber(redis.call('HGET', KEYS[1], 'version') or '-1') ~= tonumber(ARGV[1]) then return {'stale'} end
if redis.call('HGET', KEYS[1], 'status') ~= 'running' then return {'closed'} end
return redis.call('XREADGROUP', 'GROUP', ARGV[2], ARGV[3], 'COUNT', ARGV[4], 'STREAMS', KEYS[2], '>')
"""


AUTOCLAIM_LUA = r"""
if tonumber(redis.call('HGET', KEYS[1], 'version') or '-1') ~= tonumber(ARGV[1]) then return {'stale'} end
if redis.call('HGET', KEYS[1], 'status') ~= 'running' then return {'closed'} end
local result = redis.pcall('XAUTOCLAIM', KEYS[2], ARGV[2], ARGV[3], 0, ARGV[4], 'COUNT', ARGV[5])
if type(result) == 'table' and result.err and not string.find(string.lower(result.err), 'unknown redis command') then
  return redis.error_reply(result.err)
end
if not result.err then return result end
-- Redis 6.0 fallback: version checked XPENDING + XCLAIM; all returned IDs stay in PEL
-- until their atomic filter/store transition ACKs them.
local start = '-'
if ARGV[4] ~= '0-0' then start = '(' .. ARGV[4] end
local pending = redis.call('XPENDING', KEYS[2], ARGV[2], start, '+', tonumber(ARGV[5]))
if #pending == 0 then return {'0-0', {}, {}} end
local args = {KEYS[2], ARGV[2], ARGV[3], 0}
for _, row in ipairs(pending) do table.insert(args, row[1]) end
local claimed = redis.call('XCLAIM', unpack(args))
return {pending[#pending][1], claimed, {}}
"""


ENSURE_GROUPS_LUA = r"""
if tonumber(redis.call('HGET', KEYS[1], 'version') or '-1') ~= tonumber(ARGV[1]) then return {'stale'} end
local status = redis.call('HGET', KEYS[1], 'status') or 'running'
if status ~= 'running' and status ~= 'pausing' then return {'closed'} end
for i = 2, 3 do
  local t = redis.call('TYPE', KEYS[i])
  local kind = type(t) == 'table' and t.ok or t
  if kind ~= 'none' and kind ~= 'stream' then return redis.error_reply('WRONGTYPE workflow stream') end
end
local a = redis.pcall('XGROUP', 'CREATE', KEYS[2], ARGV[2], '0-0', 'MKSTREAM')
if type(a) == 'table' and a.err and not string.find(a.err, 'BUSYGROUP') then return redis.error_reply(a.err) end
local b = redis.pcall('XGROUP', 'CREATE', KEYS[3], ARGV[3], '0-0', 'MKSTREAM')
if type(b) == 'table' and b.err and not string.find(b.err, 'BUSYGROUP') then return redis.error_reply(b.err) end
return {'ready'}
"""


CLEAR_LUA = r"""
if tonumber(redis.call('HGET', KEYS[1], 'version') or '-1') ~= tonumber(ARGV[1]) then return {'stale'} end
if redis.call('HGET', KEYS[1], 'finalizing') ~= '1' or redis.call('HGET', KEYS[1], 'status') ~= 'finalizing' then
  return {'not_finalizing'}
end
for i = 1, #KEYS do redis.call('DEL', KEYS[i]) end
return {'cleared'}
"""


def candidate_signature(item) -> str:
    """Keep the established candidate identity, including normalized URL and metadata."""
    from src.news.identity import normalize_url

    url = normalize_url(str(item.url))
    payload = (
        url, item.source, item.title, item.source_excerpt, bool(item.search_query),
        sorted(set(item.search_tags)), str(item.published_at or ""),
        str(item.source_updated_at or ""),
        sha256(" ".join((item.content or "").split()).encode("utf-8")).hexdigest()
        if item.content else None,
    )
    return sha256(json.dumps(payload, ensure_ascii=False).encode()).hexdigest()


def _stream_id(value: str) -> tuple[int, int]:
    left, right = value.split("-", 1)
    return int(left), int(right)


class WorkflowStreams:
    """Redis durable workflow state for one MySQL-backed run."""

    def __init__(self, redis: Redis, run_id: UUID | str, version: int):
        self.redis = redis
        self.run_id = str(run_id).replace("-", "")
        self.version = int(version)
        self.base = f"interestread:workflow:{{{self.run_id}}}"
        self.meta = self.base + ":meta"
        self.candidates = self.base + ":candidates"
        self.urls = self.base + ":urls"
        self.quotas = self.base + ":quotas"
        self.pages = self.base + ":pages"
        self.polling = self.base + ":polling"
        self.filter_stream = self.base + ":pending_filter"
        self.store_stream = self.base + ":pending_store"
        self._filter_claim_cursor = "0-0"
        self._store_claim_cursor = "0-0"
        self._repair_cursors = {"filter": "0", "store": "0"}
        self.recovery_class = "unknown"

    @classmethod
    async def connect(cls, run_id, version, *, redis_url: str | None = None):
        url = redis_url or QueueSettings().redis_url.get_secret_value()
        redis = Redis.from_url(url, decode_responses=True, socket_timeout=5,
                               socket_connect_timeout=5, health_check_interval=30)
        await redis.ping()
        return cls(redis, run_id, version)

    async def close(self):
        await self.redis.aclose()

    async def initialize(self, max_items: int | None, tag_quotas: dict[str, int], *, resuming: bool):
        result = await self.redis.eval(INIT_LUA, 8, self.meta, self.filter_stream,
                                       self.store_stream, self.candidates, self.urls,
                                       self.quotas, self.pages, self.polling, self.version,
                                       max_items or 0,
                                       json.dumps(tag_quotas, ensure_ascii=False), int(resuming))
        if result[0] == "stale":
            raise RuntimeError("Workflow Redis execution_version 已被更新")
        self.recovery_class = result[0]
        if self.recovery_class == "critical_loss":
            logger.critical("workflow_redis_critical_state_loss run_id=%s version=%s; cursors/dedupe discarded, DB-seeded replay started; unrecoverable candidates may be lost",
                            self.run_id, self.version)
        elif self.recovery_class == "stream_only_loss":
            logger.warning("workflow_redis_stream_loss run_id=%s version=%s; compensating from candidate hash",
                           self.run_id, self.version)
        await self._migrate_legacy_candidates()
        await self.ensure_groups()
        await self.repair_missing_messages()
        result = await self.redis.eval(RECOUNT_LUA, 2, self.meta, self.candidates, self.version)
        if result[0] == "stale":
            raise RuntimeError("旧 Workflow execution_version 禁止重建统计")

    async def offer(self, signature: str, item, *, index: int, page_id: str | None = None):
        from src.news.identity import normalize_url
        record = {"signature": signature, "index": int(index), "page_id": page_id}
        try:
            raw = await self.redis.eval(OFFER_LUA, 4, self.meta, self.candidates,
                                        self.urls, self.filter_stream, self.version,
                                        signature, json.dumps(record, ensure_ascii=False),
                                        json.dumps(item.model_dump(mode="json"), ensure_ascii=False),
                                        normalize_url(str(item.url)))
        except Exception as exc:
            return "failed", {"error_type": type(exc).__name__}
        if raw[0] == "stale":
            raise RuntimeError("旧 Workflow execution_version 禁止投递候选")
        if raw[0] == "finalizing":
            raise RuntimeError("Workflow 已进入完成判定")
        if raw[0] == "closed":
            raise RuntimeError("Workflow 已进入完成判定或暂停")
        data = json.loads(raw[2]) if raw[0] == "inserted" else (
            json.loads(raw[2]) if len(raw) > 2 and raw[2] else None)
        return raw[0], data

    async def candidate(self, signature: str) -> dict | None:
        raw = await self.redis.hget(self.candidates, signature)
        if not raw:
            return None
        record = json.loads(raw)
        item_raw = await self.redis.hget(self.candidates, f"item:{signature}")
        if item_raw:
            record["item"] = json.loads(item_raw)
        if "item" in record:
            if isinstance(record["item"].get("search_tags"), dict):
                record["item"]["search_tags"] = []
        return record

    async def all_candidates(self) -> list[dict]:
        values = await self.redis.hgetall(self.candidates)
        records = {signature: json.loads(raw) for signature, raw in values.items()
                   if not signature.startswith("item:")}
        if records:
            items = await self.redis.hmget(self.candidates,
                                           *[f"item:{signature}" for signature in records])
            for signature, item_raw in zip(records, items, strict=True):
                record = records[signature]
                if item_raw:
                    record["item"] = json.loads(item_raw)
                if "item" in record and isinstance(record["item"].get("search_tags"), dict):
                    record["item"]["search_tags"] = []
        return list(records.values())

    async def _migrate_legacy_candidates(self) -> None:
        """Split older nested item JSON before any new Lua transition can re-encode it."""
        values = await self.redis.hgetall(self.candidates)
        updates = []
        for signature, raw in values.items():
            if signature.startswith("item:"):
                continue
            record = json.loads(raw)
            item = record.pop("item", None)
            if item is None:
                continue
            if isinstance(item.get("search_tags"), dict):
                item["search_tags"] = []
            filter_raw = record.get("filter_result")
            if filter_raw:
                result = json.loads(filter_raw)
                if isinstance(result.get("tags"), dict):
                    result["tags"] = []
                record["filter_result"] = json.dumps(result, ensure_ascii=False)
            updates.append((signature, json.dumps(record, ensure_ascii=False),
                            f"item:{signature}", json.dumps(item, ensure_ascii=False)))
        if updates:
            args = [self.version]
            for signature, record, item_key, item in updates:
                args.extend((signature, record, item_key, item))
            result = await self.redis.eval(MIGRATE_LUA, 2, self.meta, self.candidates, *args)
            if result[0] == "stale":
                raise RuntimeError("旧 Workflow execution_version 禁止迁移候选")

    async def ensure_groups(self):
        result = await self.redis.eval(ENSURE_GROUPS_LUA, 3, self.meta,
            self.filter_stream, self.store_stream, self.version, FILTER_GROUP, STORE_GROUP)
        if result[0] == "stale":
            raise RuntimeError("旧 Workflow execution_version 禁止重建消费组")
        return result[0]

    async def seed_committed(self, rows: dict[str, list[str]]):
        result = await self.redis.eval(SEED_LUA, 3, self.meta, self.quotas, self.candidates,
                                       self.version, json.dumps(rows, ensure_ascii=False))
        if result[0] == "stale":
            raise RuntimeError("旧 Workflow execution_version 禁止恢复已提交配额")

    async def begin_finalize(self):
        result = await self.redis.eval(FINALIZE_LUA, 4, self.meta, self.candidates,
            self.filter_stream, self.store_stream, self.version, FILTER_GROUP, STORE_GROUP)
        if result[0] != "ready":
            raise RuntimeError(f"Workflow 尚未满足完成条件: {result[0]}")

    async def clear_after_completion(self):
        result = await self.redis.eval(CLEAR_LUA, 8, self.meta, self.candidates, self.urls,
            self.quotas, self.pages, self.polling, self.filter_stream, self.store_stream, self.version)
        if result[0] == "stale":
            raise RuntimeError("旧 Workflow execution_version 禁止清理 Redis")
        if result[0] != "cleared":
            raise RuntimeError("Workflow Redis 清理未通过完成屏障")


    async def read_filter(self, consumer: str, *, count: int = 8, block_ms: int = 250):
        while self._filter_claim_cursor != "done":
            try:
                claimed, self._filter_claim_cursor = await self._autoclaim(
                    self.filter_stream, FILTER_GROUP, consumer, count, self._filter_claim_cursor)
            except Exception as exc:
                if "NOGROUP" not in str(exc):
                    raise
                await self.ensure_groups()
                await self.repair_missing_messages(limit=256)
                return []
            if claimed:
                return claimed
        try:
            result = await self.redis.eval(READGROUP_LUA, 2, self.meta, self.filter_stream,
                self.version, FILTER_GROUP, consumer, count)
            if result and result[0] == "stale":
                raise RuntimeError("旧 Workflow execution_version 禁止领取筛选消息")
            entries = self._decode_entries(result if result and result[0] != "closed" else [])
            if not entries and block_ms:
                await asyncio.sleep(block_ms / 1000)
            return entries
        except Exception as exc:
            if "NOGROUP" not in str(exc):
                raise
            await self.ensure_groups()
            await self.repair_missing_messages(limit=256)
            return []

    async def read_store(self, consumer: str, *, count: int = 100, block_ms: int = 250):
        while self._store_claim_cursor != "done":
            try:
                claimed, self._store_claim_cursor = await self._autoclaim(
                    self.store_stream, STORE_GROUP, consumer, count, self._store_claim_cursor)
            except Exception as exc:
                if "NOGROUP" not in str(exc):
                    raise
                await self.ensure_groups()
                await self.repair_missing_messages(limit=256)
                return []
            if claimed:
                return claimed
        try:
            result = await self.redis.eval(READGROUP_LUA, 2, self.meta, self.store_stream,
                self.version, STORE_GROUP, consumer, count)
            if result and result[0] == "stale":
                raise RuntimeError("旧 Workflow execution_version 禁止领取入库消息")
            entries = self._decode_entries(result if result and result[0] != "closed" else [])
            if not entries and block_ms:
                await asyncio.sleep(block_ms / 1000)
            return entries
        except Exception as exc:
            if "NOGROUP" not in str(exc):
                raise
            await self.ensure_groups()
            await self.repair_missing_messages(limit=256)
            return []

    async def _autoclaim(self, stream: str, group: str, consumer: str,
                         count: int, start: str):
        if start == "done":
            return [], "done"
        try:
            result = await self.redis.eval(AUTOCLAIM_LUA, 2, self.meta, stream,
                self.version, group, consumer, start, count)
        except Exception as exc:
            # Redis 6.0 does not implement XAUTOCLAIM; configured Redis is 7.4.
            if "unknown command" in str(exc).lower():
                raise RuntimeError("Workflow 恢复需要 Redis XAUTOCLAIM (Redis 6.2+) ") from exc
            raise
        if result and result[0] == "stale":
            raise RuntimeError("旧 Workflow execution_version 禁止认领消息")
        if not result or result[0] == "closed":
            return [], "done"
        next_cursor = result[0] or "0-0"
        rows = result[1] or []
        return ([(entry_id, dict(zip(fields[::2], fields[1::2]))
                  if isinstance(fields, list) else fields) for entry_id, fields in rows],
                "done" if next_cursor == "0-0" else next_cursor)

    @staticmethod
    def _decode_entries(result):
        decoded = []
        for _, entries in result or []:
            for entry_id, fields in entries:
                if isinstance(fields, list):
                    fields = dict(zip(fields[::2], fields[1::2]))
                decoded.append((entry_id, fields))
        return decoded

    async def finish_filter(self, signature: str, message_id: str, outcome,
                            identity: UUID | str):
        raw = outcome.model_dump(mode="json")
        tags = list(raw.get("tags") or [])
        result = await self.redis.eval(FILTER_LUA, 5, self.meta, self.candidates,
            self.quotas, self.filter_stream, self.store_stream, self.version,
            signature, json.dumps(raw, ensure_ascii=False), str(identity),
            json.dumps(tags, ensure_ascii=False), FILTER_GROUP, message_id, STORE_GROUP)
        if result[0] == "stale":
            raise RuntimeError("旧 Workflow execution_version 禁止提交筛选结果")
        if result[0] == "missing":
            raise RuntimeError("筛选消息对应的候选 Hash 记录不存在")
        if result[0] == "already_finished":
            return result[1], json.loads(result[2]) if len(result) > 2 and result[2] else {}
        return result[0], json.loads(result[1]) if len(result) > 1 and result[1] else {}

    async def finish_store(self, signature: str, message_id: str):
        result = await self.redis.eval(STORE_LUA, 3, self.meta, self.candidates,
                                       self.store_stream, self.version,
                                       signature, STORE_GROUP, message_id)
        if result[0] == "stale":
            raise RuntimeError("旧 Workflow execution_version 禁止确认入库")
        if result[0] not in ("stored",):
            raise RuntimeError(f"无法确认候选入库状态: {result[0]}")

    async def demote_unproven_stored(self, signature: str) -> str | None:
        result = await self.redis.eval(DEMOTE_UNPROVEN_LUA, 3, self.meta,
            self.candidates, self.store_stream, self.version, signature)
        if result[0] == "stale":
            raise RuntimeError("旧 Workflow execution_version 禁止恢复未证明的候选")
        if result[0] == "pending_store":
            return result[1]
        if result[0] == "stored":
            return result[1]
        return None

    async def store_page(self, page_key: str, data: dict, *, state_key: str):
        result = await self.redis.eval(PAGE_LUA, 4, self.meta, self.pages,
            self.polling, self.candidates, "save", self.version, page_key,
            json.dumps(data, ensure_ascii=False), state_key, "0", "0", "1", "1",
            state_key, "0", "[]", "0")
        if result[0] != "saved":
            raise RuntimeError(f"无法持久化搜索页面: {result[0]}")

    async def page(self, page_key: str) -> dict | None:
        raw = await self.redis.hget(self.pages, page_key)
        return json.loads(raw) if raw else None

    @staticmethod
    def page_key(source_id: str, section_key: str, keyword: str, page: int) -> str:
        raw = json.dumps([source_id, section_key, keyword, int(page)], ensure_ascii=False)
        return sha256(raw.encode()).hexdigest()

    async def polling_state(self) -> dict | None:
        raw = await self.redis.hget(self.polling, "state")
        return json.loads(raw) if raw else None

    async def advance_page(self, page_key: str, *, state_key: str, expected_page: int,
                           keyword_index: int, keyword_count: int,
                           cursor_key: str, exhausted: bool,
                           signatures: list[str], polling_snapshot: dict,
                           source_id: str | None = None):
        result = await self.redis.eval(PAGE_LUA, 4, self.meta, self.pages,
            self.polling, self.candidates, "advance", self.version, page_key, "{}",
            state_key, expected_page, keyword_index, keyword_count, cursor_key,
            json.dumps(signatures), int(exhausted),
            json.dumps(polling_snapshot, ensure_ascii=False), source_id or state_key)
        if result[0] == "cas_mismatch":
            raise RuntimeError(f"分页游标 CAS 冲突，当前页为 {result[1]}")
        if result[0] != "advanced":
            raise RuntimeError(f"分页游标没有通过 CAS 推进: {result[0]}")
        return result[0], int(result[1]) if len(result) > 1 and result[1] else None

    async def pending_counts(self) -> dict[str, int]:
        values = await self.redis.hmget(self.meta, "pending_filter", "pending_store")
        return {"pending_filter": int(values[0] or 0), "pending_store": int(values[1] or 0)}

    async def repair_missing_messages(self, *, limit: int | None = None):
        """Rebuild missing/ACKed messages from pending Hash records with version-fenced Lua."""
        if await self.ensure_groups() != "ready":
            return 0
        groups = (("pending_filter", self.filter_stream, FILTER_GROUP, "filter", "stream1_id"),
                  ("pending_store", self.store_stream, STORE_GROUP, "store", "stream2_id"))
        repaired = 0
        for state, stream, group, stage, id_field in groups:
            info = await self.redis.xinfo_groups(stream)
            group_info = next((item for item in info if item.get("name") == group), None)
            last_delivered = group_info.get("last-delivered-id", "0-0") if group_info else "0-0"
            if limit is None:
                values = await self.redis.hgetall(self.candidates)
            else:
                cursor, values = await self.redis.hscan(
                    self.candidates, cursor=int(self._repair_cursors[stage]), count=max(32, limit * 2))
                self._repair_cursors[stage] = str(cursor)
            for signature, raw in values.items():
                if signature.startswith("item:"):
                    continue
                record = json.loads(raw)
                current = record.get("state")
                stream_id = record.get(id_field)
                if current != state:
                    continue
                present = False
                if stream_id:
                    rows = await self.redis.xrange(stream, min=stream_id, max=stream_id, count=1)
                    pending = await self.redis.xpending_range(
                        stream, group, min=stream_id, max=stream_id, count=1)
                    unread = not pending and _stream_id(stream_id) > _stream_id(last_delivered)
                    present = bool(rows) and (bool(pending) or unread)
                if not present:
                    expected = stream_id or ""
                    result = await self.redis.eval(COMPENSATE_LUA, 3, self.meta,
                        self.candidates, stream, self.version, signature,
                        state, stage, expected)
                    if result[0] == "stale":
                        raise RuntimeError("旧 Workflow execution_version 禁止补投")
                    repaired += int(result[0] == "requeued")
        return repaired


async def fence_workflow_run(run_id: UUID | str, version: int, *, status: str = "paused") -> None:
    """Revoke Redis-side writes as soon as MySQL has fenced a paused execution."""
    redis = Redis.from_url(QueueSettings().redis_url.get_secret_value(), decode_responses=True,
                           socket_timeout=2, socket_connect_timeout=2)
    key = f"interestread:workflow:{{{str(run_id).replace('-', '')}}}:meta"
    try:
        result = await redis.eval(FENCE_LUA, 1, key, int(version), status)
        if result[0] == "stale":
            logger.warning("workflow_pause_redis_fence_stale run_id=%s version=%s", run_id, version)
    finally:
        await redis.aclose()

