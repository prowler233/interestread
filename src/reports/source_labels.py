"""Human-readable platform names for reports; device identifiers stay internal."""
import re

PLATFORMS = {
    'bilibili': '哔哩哔哩', 'zhihu': '知乎', 'weibo': '微博', 'xiaohongshu': '小红书',
    'douyin': '抖音', 'kuaishou': '快手', 'youtube': 'YouTube', 'twitter': 'X',
    'x': 'X', 'reddit': 'Reddit', 'github': 'GitHub', 'github-trending': 'GitHub',
    'hackernews': 'Hacker News', 'douban': '豆瓣', 'baidu': '百度', 'bing': 'Bing',
    'google': 'Google', 'tavily-web': 'Tavily', 'deepseek-web': 'DeepSeek',
    'exa-web': 'Exa', 'brave-web': 'Brave Search', 'serper-web': 'Serper', 'bocha-web': '博查',
}


def platform_label(source):
    source = str(source or '')
    match = re.match(r'^device-[0-9a-fA-F]{32}-(.+?)(?:\.[^.]+)?$', source)
    platform = match[1] if match else source
    if source.startswith('device-') and match is None:
        return '其他平台'
    if platform.startswith('feed-'):
        return '订阅来源'
    return PLATFORMS.get(platform, platform.replace('-', ' ')) if platform else '其他来源'
