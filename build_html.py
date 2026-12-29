#!/usr/bin/env python3
"""Build human-oriented HTML from AI-oriented MD.

Strategy: MD files are for AI reading (pure text: tables, code blocks, placeholders only).
HTML files are for human presentation: the baoyu-markdown-to-html skill converts the body,
then this script injects figures and interactive widgets AFTER conversion (the converter
never touches them, so <style>/<script> survive).

Placeholders in MD (invisible in rendered markdown, negligible for AI):
  <!-- fig: FILE | caption -->      -> <figure><img ...><figcaption>...</figcaption></figure>
  <!-- widget: FILE -->             -> inline the file's HTML content (self-contained style+script)

Usage:  python3 build_html.py <chapter.md> [theme]      (default theme: modern)
"""
import json
import os
import pathlib
import re
import subprocess
import sys

MD2HTML = os.path.expanduser("~/.agents/skills/baoyu-markdown-to-html/scripts/main.ts")
CHROME = "/tmp/opencode/chrome-nosandbox"

FIG_RE = re.compile(r"<!--\s*fig:\s*([^|]+?)\s*\|\s*(.+?)\s*-->")
WID_RE = re.compile(r"<!--\s*widget:\s*(.+?)\s*-->")
HEAD_RE = re.compile(r"<(h[23])([^>]*)>(.*?)</\1>", re.S)
TITLE_RE = re.compile(r"<title>(.*?)</title>", re.S)
CHAPTER_DIR = "site/html"

ENHANCE_CSS = """<style id="docs-enhance">
html{scroll-behavior:smooth}
h2[id],h3[id]{scroll-margin-top:16px}
h1.h1{background:#ecd9d2 !important}
code,pre{font-family:ui-monospace,"SF Mono",SFMono-Regular,Menlo,Consolas,"Liberation Mono","Courier New",monospace !important;letter-spacing:0}
#docs-toc{display:none;position:fixed;left:16px;top:16px;bottom:16px;width:242px;overflow-y:auto;background:#fbf9f5;border:1px solid #e7e2d8;border-radius:12px;padding:14px 10px;font-size:13px;line-height:1.6;box-sizing:border-box;z-index:50}
#docs-toc .toc-title{font-weight:700;color:#D97757;font-size:14px;padding:2px 8px 8px;border-bottom:1px solid #eee;margin-bottom:8px}
#docs-toc a{display:block;padding:3px 10px;border-radius:6px;color:#57606a;text-decoration:none;white-space:nowrap;overflow:hidden;text-overflow:ellipsis}
#docs-toc a.toc-h3{padding-left:24px;color:#8a919c}
#docs-toc a:hover{background:#efe9e1;color:#D97757}
#docs-toc a.toc-cur{background:#f3e3da;color:#D97757;font-weight:600}
#docs-toc::-webkit-scrollbar{width:4px}
#docs-toc::-webkit-scrollbar-thumb{background:#ddd;border-radius:2px}
@media(min-width:1320px){
  #docs-toc{display:block}
  body{max-width:min(1100px,calc(100vw - 320px)) !important;margin:0 24px 0 288px !important}
}
@media(min-width:900px) and (max-width:1319.98px){
  body{max-width:960px !important;margin:0 auto !important}
}
</style>"""

ENHANCE_JS = """<script>
(function(){
  var links = document.querySelectorAll('#docs-toc a');
  if(!links.length) return;
  function onScroll(){
    var cur = null;
    links.forEach(function(a){
      var el = document.getElementById(a.getAttribute('href').slice(1));
      if(el && el.getBoundingClientRect().top < 100) cur = a;
    });
    links.forEach(function(a){ a.classList.toggle('toc-cur', a === cur); });
  }
  window.addEventListener('scroll', onScroll, {passive:true});
  onScroll();
})();
</script>"""


def enhance(html: str) -> str:
    """Desktop reading enhancements: mono code font, wider body, left TOC sidebar,
    plus glossary citation superscripts/anchors."""
    # glossary citation links: superscript look for [[N]](#gloss-N) markers
    # (the converter emits <a href="#gloss-N" title="[N]">[N]</a>)
    html = html.replace(
        "</head>",
        '<style id="docs-gloss">'
        "a[href^='#gloss-']{vertical-align:super;font-size:0.75em;line-height:1;margin-left:1px}"
        "</style>\n</head>",
        1,
    )
    # anchor injection: <p ...><strong ...>[N] 名词</strong> -> <p ...><a id="gloss-N"></a><strong ...
    html = re.subn(
        r"(<p[^>]*>)\s*(<strong[^>]*>)\[(\d)\] ",
        lambda m: f"{m.group(1)}<a id=\"gloss-{m.group(3)}\"></a>{m.group(2)}[{m.group(3)}] ",
        html,
    )[0]

    entries = []

    def head_repl(m):
        tag, attrs, inner = m.group(1), m.group(2), m.group(3)
        text = re.sub(r"<[^>]+>", "", inner).strip()
        hid = f"toc-{len(entries)}"
        entries.append((tag, hid, text))
        return f"<{tag}{attrs} id=\"{hid}\">{inner}</{tag}>"

    html = HEAD_RE.sub(head_repl, html)
    if not entries:
        return html

    nav = ['<nav id="docs-toc"><div class="toc-title">目录</div>']
    for tag, hid, text in entries:
        cls = "toc-h3" if tag == "h3" else "toc-h2"
        nav.append(f'<a class="{cls}" href="#{hid}">{text}</a>')
    nav.append("</nav>")

    html = html.replace("</head>", ENHANCE_CSS + "\n</head>", 1)
    if 'class="fig-viewer"' in html:
        html = html.replace("</head>", FIG_VIEWER_CSS + "\n</head>", 1)
    body_open = re.search(r"<body[^>]*>", html)
    if body_open:
        html = html[:body_open.end()] + "\n" + "".join(nav) + html[body_open.end():]
    html = html.replace("</body>", ENHANCE_JS + "\n</body>", 1)
    if 'class="fig-viewer"' in html:
        html = html.replace("</body>", FIG_VIEWER_JS + "\n</body>", 1)
    return html


FIG_VIEWER_CSS = """<style id="docs-figviewer">
.fig-viewer{position:relative;margin:24px 0;border:1px solid #e5e8eb;border-radius:12px;background:#fbf9f5;overflow:hidden}
.fig-stage{min-height:120px;overflow:hidden;cursor:grab;touch-action:none;display:flex;align-items:flex-start;justify-content:center;padding-top:12px;padding-bottom:12px;box-sizing:border-box}
.fig-stage:active{cursor:grabbing}
.fig-inner{transform-origin:0 0;display:block;width:100%;line-height:0}
.fig-inner img{width:100%;max-width:100%;height:auto;user-select:none;-webkit-user-drag:none}
.fig-bar{position:absolute;top:10px;right:10px;display:flex;gap:4px;z-index:5;background:rgba(255,255,255,.94);border:1px solid #e0dbd2;border-radius:10px;padding:4px 6px;box-shadow:0 1px 4px rgba(0,0,0,.08)}
.fig-bar button{width:30px;height:30px;border:none;border-radius:8px;background:transparent;font-size:15px;line-height:1;cursor:pointer;color:#57606a;font-family:inherit}
.fig-bar button:hover{background:#efe9e1;color:#D97757}
.fig-hint{position:absolute;left:10px;bottom:10px;font-size:11.5px;color:#a09a90;background:rgba(255,255,255,.85);border-radius:6px;padding:2px 8px;z-index:5;pointer-events:none}
.fig-cap{font-size:13px;color:#57606a;text-align:center;padding:8px 12px;border-top:1px solid #eee}
.fig-viewer:fullscreen{border-radius:0;background:#fff}
.fig-viewer:fullscreen .fig-stage{height:100vh !important;min-height:100vh !important}
</style>"""

FIG_VIEWER_JS = """<script>
(function(){
  function clamp(v,a,b){return Math.min(b,Math.max(a,v));}
  function initViewer(v){
    var stage=v.querySelector('.fig-stage'),inner=v.querySelector('.fig-inner');
    if(!stage||!inner)return;
    var img=inner.querySelector('img');
    var st={s:1,x:0,y:0};
    function apply(){inner.style.transform='translate('+st.x+'px,'+st.y+'px) scale('+st.s+')';}
    function zoomAt(px,py,k){
      var ns=clamp(st.s*k,0.2,8);if(ns===st.s)return;
      st.x=px-(px-st.x)*(ns/st.s);st.y=py-(py-st.y)*(ns/st.s);st.s=ns;apply();
    }
    // Adapt stage height to image aspect ratio (no fixed height)
    var MAX_H=960,MIN_H=120,PAD=24;
    function adaptHeight(){
      if(document.fullscreenElement===v)return;
      var iw=img&&img.naturalWidth, ih=img&&img.naturalHeight;
      // before the resource loads, fall back to the baked width/height
      // attributes so the reserved box already matches the final aspect ratio
      if(!iw&&img&&img.getAttribute('width')){
        iw=+img.getAttribute('width'); ih=+img.getAttribute('height');
      }
      var want=MIN_H;
      if(iw){
        want=clamp(Math.ceil(stage.clientWidth*ih/iw)+PAD,MIN_H,MAX_H);
      }
      // change-guard: only touch style when value actually differs, so a
      // resize->write->layout->resize feedback loop (e.g. scrollbar toggling
      // inside an embedding webview) dies on the second pass instead of
      // flickering forever
      if(parseInt(stage.style.height,10)!==want)stage.style.height=want+'px';
    }
    if(img){
      if(img.complete)adaptHeight();
      else img.addEventListener('load',adaptHeight);
    }
    // rAF-debounced resize handler (batch bursts into one recompute per frame)
    var rafPending=0;
    function scheduleAdapt(){
      if(rafPending)return;
      rafPending=requestAnimationFrame(function(){rafPending=0;adaptHeight();});
    }
    window.addEventListener('resize',scheduleAdapt);
    document.addEventListener('fullscreenchange',function(){
      if(document.fullscreenElement===v)stage.style.height='';
      else adaptHeight();
    });
    stage.addEventListener('wheel',function(e){
      if(!(e.ctrlKey||e.metaKey))return;
      e.preventDefault();
      var r=stage.getBoundingClientRect();
      zoomAt(e.clientX-r.left,e.clientY-r.top,e.deltaY<0?1.18:1/1.18);
    },{passive:false});
    var pts=new Map(),lastDist=0,lastMid=null;
    stage.addEventListener('pointerdown',function(e){pts.set(e.pointerId,e);try{stage.setPointerCapture(e.pointerId);}catch(_){}});
    stage.addEventListener('pointermove',function(e){
      if(!pts.has(e.pointerId))return;pts.set(e.pointerId,e);
      var a=Array.from(pts.values());
      if(a.length===1){
        if(lastMid){st.x+=a[0].clientX-lastMid.x;st.y+=a[0].clientY-lastMid.y;apply();}
        lastMid={x:a[0].clientX,y:a[0].clientY};
      }else if(a.length===2){
        var d=Math.hypot(a[0].clientX-a[1].clientX,a[0].clientY-a[1].clientY);
        var mid={x:(a[0].clientX+a[1].clientX)/2,y:(a[0].clientY+a[1].clientY)/2};
        var r=stage.getBoundingClientRect();
        if(lastDist)zoomAt(mid.x-r.left,mid.y-r.top,d/lastDist);
        lastDist=d;lastMid=null;
      }
    });
    function up(e){pts.delete(e.pointerId);lastMid=null;lastDist=0;}
    stage.addEventListener('pointerup',up);stage.addEventListener('pointercancel',up);
    stage.addEventListener('dblclick',function(){st={s:1,x:0,y:0};apply();adaptHeight();});
    function centerZoom(k){var b=stage.getBoundingClientRect();zoomAt(b.width/2,b.height/2,k);}
    v.querySelector('[data-act=zin]').onclick=function(){centerZoom(1.3);};
    v.querySelector('[data-act=zout]').onclick=function(){centerZoom(1/1.3);};
    v.querySelector('[data-act=fit]').onclick=function(){st={s:1,x:0,y:0};apply();adaptHeight();};
    v.querySelector('[data-act=full]').onclick=function(){
      if(document.fullscreenElement){document.exitFullscreen();}
      else if(v.requestFullscreen){v.requestFullscreen();}
    };
  }
  document.querySelectorAll('.fig-viewer').forEach(initViewer);
})();
</script>"""

CHAPTER_NAV_CSS = """<style id="docs-chapnav">
#chapter-nav{margin:56px 0 8px;padding:18px 20px;background:#fbf9f5;border:1px solid #e7e2d8;border-radius:12px;font-size:14px;line-height:1.6}
#chapter-nav .cn-title{font-weight:700;color:#D97757;font-size:14px;margin:0;padding:0 0 10px;border-bottom:1px solid #eee}
#chapter-nav ol{list-style:none;margin:10px 0 0;padding:0;display:grid;grid-template-columns:repeat(auto-fill,minmax(230px,1fr));gap:4px 12px}
#chapter-nav a{display:block;padding:6px 10px;border-radius:8px;color:#57606a;text-decoration:none;white-space:nowrap;overflow:hidden;text-overflow:ellipsis}
#chapter-nav a:hover{background:#efe9e1;color:#D97757}
#chapter-nav .cn-num{display:inline-block;min-width:28px;color:#D97757;font-weight:700;font-size:12.5px;font-family:ui-monospace,"SF Mono",SFMono-Regular,Menlo,Consolas,"Liberation Mono","Courier New",monospace}
#chapter-nav .cn-cur{display:block;padding:6px 10px;border-radius:8px;background:#f3e3da;color:#D97757;font-weight:600;white-space:nowrap;overflow:hidden;text-overflow:ellipsis}
#chapter-nav .cn-home{display:inline-block;margin-top:12px;padding:5px 12px;border:1px solid #e7e2d8;border-radius:8px;background:#fff;color:#57606a;text-decoration:none}
#chapter-nav .cn-home:hover{color:#D97757;border-color:#D97757}
</style>"""


def add_chapter_nav(html: str, page: pathlib.Path) -> str:
    """Append the cross-chapter navigation block at the end of the page."""
    root = pathlib.Path(__file__).resolve().parent
    html = re.sub(r'<style id="docs-chapnav">.*?</style>\n?', "", html, flags=re.S)
    html = re.sub(r'<nav id="chapter-nav">.*?</nav>\n?', "", html, flags=re.S)
    items = []
    for other in sorted(root.glob(f"*/{CHAPTER_DIR}/*.html")):
        title = TITLE_RE.search(other.read_text(encoding="utf-8"))
        text = title.group(1).split("：", 1)[-1].strip() if title else other.stem
        label = f'<span class="cn-num">{other.parts[-4][:2]}</span>{text}'
        if other == page.resolve():
            items.append(f'<li><span class="cn-cur">{label}</span></li>')
            continue
        rel = pathlib.Path(os.path.relpath(other, page.parent)).as_posix()
        items.append(f'<li><a href="{rel}">{label}</a></li>')
    home = pathlib.Path(os.path.relpath(root / "index.html", page.parent)).as_posix()
    nav = (
        f'<nav id="chapter-nav"><div class="cn-title">章节导航</div>'
        f'<ol>{"".join(items)}</ol>'
        f'<a class="cn-home" href="{home}">返回目录页</a>'
        f"</nav>"
    )
    html = html.replace("</head>", CHAPTER_NAV_CSS + "\n</head>", 1)
    return html.replace("</body>", nav + "\n</body>", 1)


def build(md_path: str, theme: str = "modern") -> None:
    md = pathlib.Path(md_path).resolve()
    base = md.parent
    src = md.read_text(encoding="utf-8")

    injects = []  # (marker, html)

    def fig_repl(m):
        rel, caption = m.group(1).strip(), m.group(2).strip()
        img = base / rel
        if not img.exists():
            sys.exit(f"error: figure not found: {img}")
        html_dir = base / "html"
        src = os.path.relpath(img, html_dir)
        # bake intrinsic size into the img tag so the browser reserves the
        # correct aspect-ratio box BEFORE the SVG loads (no-CLS); otherwise a
        # lazy/virtualized previewer remounts the img, it loads, and the stage
        # jumps from min-height 120px to ~900px -> visible flicker on scroll
        dims = ""
        try:
            head = img.read_text(encoding="utf-8", errors="ignore")[:400]
            dm = re.search(r'<svg[^>]*?width="(\d+\.?\d*)"[^>]*?height="(\d+\.?\d*)"', head)
            if dm:
                dims = f' width="{int(float(dm.group(1)))}" height="{int(float(dm.group(2)))}"'
        except OSError:
            pass
        frag = (
            f'<div class="fig-viewer">'
            f'<div class="fig-stage"><span class="fig-inner"><img src="{src}"{dims} alt="{caption}"/></span></div>'
            f'<div class="fig-bar">'
            f'<button data-act="zin" title="放大">&#65291;</button>'
            f'<button data-act="zout" title="缩小">&#65293;</button>'
            f'<button data-act="fit" title="复位">&#10226;</button>'
            f'<button data-act="full" title="全屏查看">&#9974;</button>'
            f'</div>'
            f'<div class="fig-hint">Ctrl+滚轮缩放 · 拖拽平移 · 双击复位</div>'
            f'<div class="fig-cap">{caption}</div>'
            f"</div>"
        )
        mk = f"MD2HTMLINJ{len(injects)}"
        injects.append((mk, frag))
        return f"\n{mk}\n"

    def wid_repl(m):
        rel = m.group(1).strip()
        wf = base / rel
        if not wf.exists():
            sys.exit(f"error: widget not found: {wf}")
        mk = f"MD2HTMLINJ{len(injects)}"
        injects.append((mk, wf.read_text(encoding="utf-8")))
        return f"\n{mk}\n"

    tmp = FIG_RE.sub(fig_repl, src)
    tmp = WID_RE.sub(wid_repl, tmp)

    tmp_md = base / (md.stem + ".build.md")
    tmp_md.write_text(tmp, encoding="utf-8")

    env = dict(os.environ, BAOYU_CHROME_PATH=CHROME)
    r = subprocess.run(
        ["npx", "tsx", MD2HTML, str(tmp_md), "--theme", theme, "--keep-title",],
        capture_output=True, text=True, env=env, cwd=str(base), timeout=300,
    )
    if r.returncode != 0:
        sys.exit("converter failed:\n" + r.stderr[-2000:])

    out_html = base / (md.stem + ".build.html")
    if not out_html.exists():
        # converter names output by replacing .md suffix
        out_html = tmp_md.with_suffix(".html")
    html = out_html.read_text(encoding="utf-8")

    used = 0
    for mk, frag in injects:
        pat = re.compile(r"<p[^>]*>\s*" + mk + r"\s*</p>")
        html, k = pat.subn(frag, html)
        if k == 0:
            html, k = re.subn(re.escape(mk), frag, html)
        used += k

    html = enhance(html)

    html_dir = base / "html"
    html_dir.mkdir(exist_ok=True)
    final = html_dir / (md.stem + ".html")
    html = add_chapter_nav(html, final)
    final.write_text(html, encoding="utf-8")
    out_html.unlink(missing_ok=True)
    tmp_md.unlink(missing_ok=True)
    for bak in base.glob(md.stem + ".build.html.bak-*"):
        bak.unlink()

    print(f"OK: {final}  ({used}/{len(injects)} placeholders injected)")
    if used != len(injects):
        print("WARNING: some placeholders were not consumed!", file=sys.stderr)


if __name__ == "__main__":
    if len(sys.argv) < 2:
        sys.exit(__doc__)
    build(sys.argv[1], sys.argv[2] if len(sys.argv) > 2 else "modern")
