"""复用已保存分析结果生成离线 HTML 报告；不触发采集或模型调用。"""
from collections import Counter
from datetime import timedelta, timezone
import base64
import hashlib
import json
from html import escape
from pathlib import Path
from string import Template
from urllib.parse import urlsplit

from src.analysis.service import MODEL_FAILURE_MESSAGES, analysis_result
from src.reports.evaluation import evaluate, saved_review
from src.reports.conclusion import brief_rows
from src.reports.overview import history, overview, agent_topics
from src.sources.page_fetch import concise_excerpt
from src.tasks.runs import RunNotFound, RunResultUnavailable, require_run

REPORT_ROOT = Path(__file__).resolve().parent / "templates"


def report_csp(*, preview=False):
    """仅允许随应用发布的固定渲染脚本，模型内容不能形成可执行脚本。"""
    script = (REPORT_ROOT / "visualizations.js").read_text(encoding="utf-8")
    digest = base64.b64encode(hashlib.sha256(script.encode()).digest()).decode()
    ancestors = "'self'" if preview else "'none'"
    return ("default-src 'none'; style-src 'unsafe-inline'; script-src 'sha256-" + digest +
            f"'; base-uri 'none'; frame-ancestors {ancestors}; form-action 'none'")


def paragraphs(value):
    """模型文字始终作为纯文本输出，不解释为 HTML 或脚本。"""
    return "".join("<p>" + escape(part).replace("\n", "<br>") + "</p>"
                   for part in str(value).split("\n\n") if part.strip())


def public_link(url):
    """参考链接只允许无凭据的 HTTP(S) 地址。"""
    try:
        parts = urlsplit(url)
        return parts.scheme.lower() in ("http", "https") and bool(parts.hostname) and not parts.username and not parts.password
    except ValueError:
        return False


def evidence_overview(used, limit):
    """只统计最终引用和图表实际使用的资料，域名按原文主机名区分。"""
    if not used:
        return '<p class="empty">暂无可统计的引用资料。</p>'
    hosts = Counter()
    for source in used:
        url = source.get("url") or ""
        if public_link(url):
            host = urlsplit(url).hostname.rstrip(".")
            if host:
                hosts[host] += 1
    total = len(used)
    largest = max(hosts.values(), default=0)
    share = f"{largest / total:.1%}" if largest else "—"
    metrics = (("引用资料（篇）", total), ("已识别域名", len(hosts)), ("单一域名最高占比", share))
    cards = "".join(f"<div><dt>{label}</dt><dd>{value}</dd></div>" for label, value in metrics)
    missing = total - sum(hosts.values())
    note = "按资讯 ID 去重，含图表样本。域名按原文链接统计，占比分母为全部引用资料。"
    if missing:
        note += f"有 {missing} 篇无法识别域名。"
    bars = ""
    if len(hosts) > 1:
        rows = "".join(
            f'<li><span>{escape(host)}</span><meter min="0" max="{total}" value="{count}"></meter>'
            f'<span>{count} 篇 · {count / total:.1%}</span></li>'
            for host, count in hosts.most_common(limit))
        bars = '<h3>引用资料按域名分布' + (f'（前 {limit}）' if len(hosts) > limit else '') + '</h3><ul>' + rows + '</ul>'
    return f'<dl class="metrics">{cards}</dl><p class="visual-meta">{note}</p>{bars}'


def quality_chart(metrics):
    total = metrics["findings"]
    target = metrics["policy"]["min_cited_items"]
    rows = [("可关联来源", metrics["with_source"]),
            (f"引用 ≥ {target} 篇", metrics["meeting_citation_target"])]
    review = metrics["review"]
    status = "尚未人工复核"
    labels = {"supported": "原文支持", "uncertain": "待核实", "contradicted": "存在冲突"}
    if review:
        status = "已回答问题" if review["answered"] else "未回答问题"
        rows.extend((label, metrics["review_counts"][key]) for key, label in labels.items())
    bars = "".join(f'<li><span>{label}</span><meter max="{total}" value="{n}"></meter>'
                   f'<span>{n}/{total} · {n / total:.0%}</span></li>' for label, n in rows) if total else ""
    links = []
    for index, count in enumerate(metrics["cited_items_per_finding"]):
        verdict = review["verdicts"][index] if review else "unrated"
        links.append(f'<a class="verdict {verdict}" href="#finding-{index+1}">发现 {index+1:02} · '
                     f'{count} 篇 · {labels.get(verdict, "未复核")}</a>')
    return ('<h3>发现复核 · ' + status + '</h3><ul>' + bars + '</ul>'
            '<div class="review-links">' + "".join(links) + '</div>'
            f'<p class="visual-meta">{total} 项发现 · {metrics["limitations"]} 项限制 · 引用覆盖不代表事实准确率</p>')


def render(template, **fields):
    return Template((REPORT_ROOT / template).read_text(encoding="utf-8")).substitute(
        css=(REPORT_ROOT / "analysis_report.css").read_text(encoding="utf-8"), **fields)


def render_analysis_report(result, *, question, generated_at=None, preview=False, review=None, stats=None):
    """以服务端来源表生成编号、标题和链接，不让模型自行拼接报告 HTML。"""
    data = result.model_dump(mode="json")
    analysis = data["analysis"] or {"summary": "本次调查尚未形成可展示的结论。", "findings": [], "limitations": []}
    question = analysis.get("title") or question
    headings = analysis.get("headings",[])
    findings = analysis["findings"]
    sources = {str(source["news_item_id"]): source for source in data["sources"]}
    presentation = data.get("presentation") or {}
    modern = presentation.get("protocol") == "evidence_views_v1"
    numbers, used, first_use = {}, [], {}
    for index, finding in enumerate(findings, 1):
        for citation in finding["citations"]:
            identity = str(citation["news_item_id"])
            if identity not in numbers:
                numbers[identity] = len(numbers) + 1
                used.append(sources.get(identity, {"news_item_id": identity, "title": "来源标题未记录", "url": ""}))
                first_use[identity] = f"finding-{index}"
    datasets = {item["dataset_id"]: item for item in presentation.get("datasets", [])}
    for index, view in enumerate(presentation.get("components", []), 1):
        for item in datasets[view["dataset_id"]]["provenance"]:
            identity = item["news_item_id"]
            if identity not in numbers:
                numbers[identity] = len(numbers) + 1
                used.append(sources.get(identity, item))
                first_use[identity] = f"visual-{index}"
    sections = []
    for index, finding in enumerate(findings, 1):
        citations, quotes, seen = [], [], set()
        for citation in finding["citations"]:
            identity = str(citation["news_item_id"])
            number = numbers[identity]
            source = sources.get(identity, {})
            if identity not in seen:
                citations.append(f'<a class="cite" href="#source-{number}" aria-label="参考来源 {number}">[{number}]</a>')
                seen.add(identity)
            quotes.append('<figure><blockquote>' + escape(citation["quote"]) +
                          '</blockquote><figcaption><a href="#source-' + str(number) + '">' +
                          escape(source.get("title") or "来源标题未记录") + '</a></figcaption></figure>')
        heading = headings[index-1] if index<=len(headings) else {}
        label = escape(heading.get("topic") or f"发现 {index:02}")
        subtitle = escape(heading.get("subtitle",""))
        sections.append(f'<article id="finding-{index}" class="finding"><div class="finding-label">{label}</div><h3>{subtitle}</h3>' +
                        '<div class="prose">' + paragraphs(finding["text"]) + '</div><div class="citations">' +
                        '参考依据 ' + "".join(citations) + '</div><details class="evidence"><summary>查看原文证据（' +
                        str(len(quotes)) + '）</summary>' + "".join(quotes) + '</details></article>')
    references = []
    for source in used:
        identity = str(source["news_item_id"])
        number = numbers[identity]
        title, url = str(source.get("title") or "来源标题未记录"), str(source.get("url") or "")
        if public_link(url):
            title_html = f'<a class="ref-title" href="{escape(url, quote=True)}" target="_blank" rel="noopener noreferrer">{escape(title)}</a>'
            url_html = f'<a class="ref-url" href="{escape(url, quote=True)}" target="_blank" rel="noopener noreferrer">{escape(url)}</a>'
        else:
            title_html = '<span class="ref-title">' + escape(title) + '</span>'
            url_html = '<span class="ref-url">' + escape(url or "原文链接未记录") + '</span>'
        references.append(f'<li id="source-{number}" class="reference"><span class="ref-number">[{number}]</span><div>' +
                          title_html + url_html + f'<a class="backlink" href="#{first_use[identity]}">返回引用处 ↑</a></div></li>')
    toc = ['<a href="#overview">01　调查概览</a>', '<a href="#brief">简短结论</a>', '<a href="#findings">02　分析发现</a>']
    for i in range(len(findings)):
        text = headings[i]["subtitle"] if i<len(headings) else f"发现 {i+1:02}"
        toc.append(f'<a class="minor" href="#finding-{i+1}">{escape(text)}</a>')
    toc.extend(['<a href="#limitations">03　分析限制</a>', '<a href="#references">04　参考来源</a>'])
    limitations = analysis["limitations"]
    is_partial = data["status"] != "success"
    date_text = (generated_at.astimezone(timezone(timedelta(hours=8))).strftime("%Y-%m-%d %H:%M UTC+08:00")
                 if generated_at is not None else "时间未记录")
    rows = brief_rows(analysis["summary"])
    summary_html = ('<dl class="brief-conclusion">' + "".join(
        '<div class="conclusion-row"><dt>' + label + '</dt><dd>' + escape(value) + '</dd></div>'
        for label, value in rows) + '</dl>') if rows else paragraphs(analysis["summary"])
    visualizations = ""
    if modern and presentation.get("components"):
        fallback = []
        for index, view in enumerate(presentation["components"], 1):
            dataset = datasets[view["dataset_id"]]
            fallback.append(f'<article id="visual-{index}"><h3>' + escape(view["title"]) + '</h3><p>' + escape(dataset["scope"]) +
                            '</p><table class="data-table"><thead><tr><th>分组</th><th>数量（篇）</th></tr></thead><tbody>' +
                            ''.join('<tr><td>' + escape(row["label"]) + '</td><td>' + str(row["value"]) + '</td></tr>'
                                    for row in dataset["rows"]) + '</tbody></table></article>')
        payload = json.dumps({**presentation, "source_numbers": numbers, "findings": findings}, ensure_ascii=False)
        payload = payload.replace("&", "\\u0026").replace("<", "\\u003c").replace(">", "\\u003e")
        visualizations = ('<section id="visualizations" class="section"><h2>调查数据</h2>' +
                          '<div id="visualization-root" class="visual-grid"></div>' +
                          '<div id="visualization-fallback">' + ''.join(fallback) + '</div></section>' +
                          '<script type="application/json" id="visualization-data">' + payload + '</script>' +
                          '<script>' + (REPORT_ROOT / "visualizations.js").read_text(encoding="utf-8") + '</script>')
        toc.insert(0, '<a href="#visualizations">调查数据</a>')
    metrics = evaluate(result, review) if result.analysis else None
    if not rows and len(analysis["summary"]) > 80:
        summary_html = '<details><summary>展开完整结论</summary>' + summary_html + '</details>'
    return render("analysis_report.html",
        page_title=escape(question, quote=True), question=escape(question),
        preview='<div class="preview">版式示例 · 以下内容为虚构示例，不代表真实调查</div>' if preview else "",
        generated_at=escape(date_text), overview=stats if stats is not None else (evidence_overview(used, metrics["policy"]["domain_limit"]) if metrics else ""),
        quality=quality_chart(metrics) if metrics and (stats is None or review) else "",
        badge='<span class="badge' + (' partial' if is_partial else '') + '">' +
              ('部分完成' if is_partial else '已完成') + '</span>',
        notice='<p class="notice">本次调查尚有未完成事项，请结合分析限制阅读结论。</p>' if is_partial else "",
        toc="".join(toc), summary=summary_html,
        visualizations=visualizations,
        details_open='<details class="report-details"><summary>展开详细分析、限制与原始证据</summary>',
        details_close='</details>',
        findings="".join(sections) or '<p class="empty">当前证据尚不足以形成可靠发现。</p>',
        limitations='<ul class="limits">' + "".join('<li>' + escape(value) + '</li>' for value in limitations) + '</ul>'
                    if limitations else '<p class="empty">本次分析未列出额外限制。</p>',
        references='<ol class="references">' + "".join(references) + '</ol>' if references
                   else '<p class="empty">暂无实际引用的参考来源。</p>')


async def get_analysis_report(sessions, run_id, *, owner_id=None):
    """读取本人已完成报告。"""
    try:
        run = await require_run(sessions, run_id, owner_id=owner_id)
    except RunNotFound:
        from sqlalchemy import select
        from src.db.tables import report_archives
        scope = [report_archives.c.run_id == run_id]
        if owner_id is None:
            scope.append(report_archives.c.owner_id.is_(None))
        else:
            scope.append(report_archives.c.owner_id == owner_id)
        async with sessions() as session:
            archived = await session.scalar(select(report_archives.c.html).where(*scope))
        if archived is not None:
            return archived
        raise
    if run["resolved_mode"] != "agent" and run["status"] not in ("success","partial"):
        raise RunResultUnavailable("该任务尚无报告")
    prior = await history(sessions,run) if run["finished_at"] else []
    if run["resolved_mode"] != "agent":
        return await workflow_report(sessions,run,prior)
    result = await analysis_result(sessions, run_id, run=run, owner_id=owner_id)
    if result.analysis is None:
        reason = MODEL_FAILURE_MESSAGES.get(result.termination_reason)
        raise RunResultUnavailable(reason or "该任务尚无可展示的分析报告，请查看任务状态和错误记录")
    question = run["config_snapshot"].get("analysis", {}).get("question") or "事件调查报告"
    return render_analysis_report(result, question=question, generated_at=run.get("finished_at"),
                                  review=await saved_review(sessions, result),
                                  stats=overview(run,{s["news_item_id"]:run["summary"].get("report_sources",{}).get(s["news_item_id"],s.get("source_id","库内资料")) for s in result.sources},
                                      agent_topics(result.analysis.model_dump()).items(),prior,
                                      sum(len(f.citations) for f in result.analysis.findings)))


async def workflow_report(sessions,run,prior):
    from sqlalchemy import select
    from src.db.tables import collection_observations as obs, news_items as news
    o,n = obs.c,news.c
    query = select(o.position,o.source_id,o.ai_summary,o.tags,n.id,n.title,n.url,n.source_excerpt).select_from(
        obs.join(news,n.id==o.news_item_id)).where(o.run_id==run["id"],n.owner_id==run["owner_id"],
                                              o.filter_status=="kept").order_by(o.position)
    async with sessions() as session:
        rows = (await session.execute(query)).mappings().all()
    cfg = run["config_snapshot"].get("filter",{}).get("keyword",{})
    topics = cfg.get("topics") or [{"id":"all","title":"本期资讯","sections":[{"id":"all","title":"全部收录"}]}]
    matches = run["summary"].get("sections",[])
    toc,sections,distribution = ['<a href="#overview">本期概览</a>'],[],[]
    for i,topic in enumerate(topics,1):
        title = escape(topic["title"])
        toc.append(f'<a href="#topic-{i}">{i:02}　{title}</a>')
        sections.append(f'<section class="section" id="topic-{i}"><h2><span class="section-number">{i:02}</span>{title}</h2>')
        included = set()
        for section in topic["sections"]:
            found = {}
            for row in rows:
                label = f"{topic['title']} / {section['title']}"
                tagged = label in (row["tags"] or [])
                legacy = (row["position"] - 1 < len(matches)
                          and section["id"] in matches[row["position"] - 1])
                if section["id"]=="all" or tagged or legacy:
                    found[str(row["id"])] = row
            included.update(found)
            sections.append(f'<h3>{escape(section["title"])} · {len(found)}</h3>')
            if not found:
                sections.append('<p class="empty">本期暂无相关资讯</p>')
            for row in found.values():
                link = escape(row["title"])
                if public_link(row["url"]):
                    link = f'<a href="{escape(row["url"])}" rel="noopener noreferrer">{link} ↗</a>'
                # 无 AI 摘要时只展示清洗并限长的来源摘要，避免整页导航/长文挤满报告。
                summary_text = row["ai_summary"] or concise_excerpt(row["source_excerpt"] or "", 300)
                from src.reports.source_labels import platform_label
                sections.append(f'<article class="story">{link}<small>{escape(platform_label(row["source_id"]))}</small>'
                                + paragraphs(summary_text)+'</article>')
        distribution.append((topic["title"],included))
        sections.append("</section>")
    items = {str(r["id"]):r["source_id"] for r in rows}
    return render("workflow_report.html",title=escape(cfg.get("name","Workflow")),toc="".join(toc),
        date=run["finished_at"].astimezone(timezone(timedelta(hours=8))).strftime("%Y-%m-%d %H:%M UTC+08:00"),status="已完成" if run["status"]=="success" else "部分完成",
        overview=overview(run,items,distribution,prior),sections="".join(sections))
