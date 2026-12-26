"""Render the resource-library card layout without running its watcher."""
import re
import time
from pathlib import Path

_NOTO_CJK = Path('/usr/share/fonts/opentype/noto')
FONT_REG = str(_NOTO_CJK / 'NotoSansCJK-Regular.ttc')
FONT_BOLD = str(_NOTO_CJK / 'NotoSansCJK-Bold.ttc')
# The Debian Noto collection stores Simplified Chinese at face index 2.
FONT_CJK_INDEX = 2
FONT_THAI = str(Path.home() / '.fonts' / 'NotoSansThai-Regular.ttf')

def resolution_of(item):
    """从文件名推分辨率：2160p→3840x2160，1080p→1920x1080，720p→1280x720"""
    z = str(item.get('zname') or '').upper()
    m = re.search(r'(2160|1080|720|480)P', z)
    if not m:
        return ''
    mp = {'2160': '3840 x 2160', '1080': '1920 x 1080',
          '720': '1280 x 720', '480': '854 x 480'}
    return mp.get(m.group(1), '')


def subtitle_brief(item):
    """从文件名提取字幕/配音标签"""
    z = str(item.get('zname') or '')
    out = []
    if '简繁英' in z or ('简' in z and '繁' in z and '英' in z):
        out.append('简繁英')
    elif '简繁' in z:
        out.append('简繁')
    elif '中文字幕' in z or '中字' in z:
        out.append('中字')
    elif '双语' in z:
        out.append('双语')
    if '国语配音' in z:
        out.append('国语')
    return ' '.join(out)


def _is_thai(ch):
    return '\u0e00' <= ch <= '\u0e7f'


def wrap_mixed(draw, text, f_main, f_thai, max_w, max_lines=2):
    """按实际字体宽度折行（中英用中文字体、泰文用泰文字体）"""
    lines, cur, w = [], '', 0.0
    for ch in str(text):
        f = f_thai if (f_thai and _is_thai(ch)) else f_main
        cw = draw.textlength(ch, font=f)
        if w + cw > max_w and cur:
            lines.append(cur)
            if len(lines) >= max_lines:
                return lines
            cur, w = ch, cw
        else:
            cur += ch
            w += cw
    if cur:
        lines.append(cur)
    return lines[:max_lines]


def draw_mixed(draw, xy, text, font_main, font_thai, fill, max_w=None):
    """按脚本分段绘制（泰文用泰文字体，其余用中文字体），避免出现方框乱码"""
    x, y = xy
    if not font_thai:
        draw.text((x, y), str(text), font=font_main, fill=fill)
        return
    buf, cur_thai = '', None
    for ch in str(text):
        th = _is_thai(ch)
        if cur_thai is None or th == cur_thai:
            buf += ch
            cur_thai = th
        else:
            f = font_thai if cur_thai else font_main
            draw.text((x, y), buf, font=f, fill=fill)
            x += draw.textlength(buf, font=f)
            buf, cur_thai = ch, th
    if buf:
        f = font_thai if cur_thai else font_main
        draw.text((x, y), buf, font=f, fill=fill)


def _wrap(draw, text, font, max_w):
    """按像素宽度折行（中英混排，逐字符累加）"""
    lines, cur = [], ''
    for ch in str(text):
        if ch == '\n':
            lines.append(cur); cur = ''; continue
        t = cur + ch
        if draw.textlength(t, font=font) > max_w and cur:
            lines.append(cur); cur = ch
        else:
            cur = t
    if cur:
        lines.append(cur)
    return lines


def render_card(items, meta, magnets, out_path, artwork, target_w=1080, extra_items=None):
    """extra_items: 同一部片的其他版本/集数种子列表；非空时追加渲染到底部资源块（1️⃣2️⃣3️⃣…）。"""
    """影视信息卡片：海报做暗化模糊背景，整体深色风格"""
    from PIL import Image, ImageDraw, ImageFont, ImageFilter

    k = float(target_w) / 1080.0
    S = lambda v: int(round(v * k))

    PADX, PADY = S(44), S(38)
    PW, PH = S(240), S(360)
    GAP = S(30)

    def font(path, size):
        return ImageFont.truetype(path, S(size), index=FONT_CJK_INDEX)

    f_title = font(FONT_BOLD, 40)
    f_lab = font(FONT_BOLD, 27)
    f_val = font(FONT_REG, 28)
    f_sec = font(FONT_BOLD, 27)
    f_body = font(FONT_REG, 23)
    f_name = font(FONT_REG, 21)
    f_meta = font(FONT_REG, 20)
    f_num = font(FONT_BOLD, 19)
    try:
        f_thai = ImageFont.truetype(FONT_THAI, S(38))
        f_thai_lab = ImageFont.truetype(FONT_THAI, S(28))
    except Exception:
        f_thai = f_thai_lab = None

    LINE_NAME = S(31)

    title = str(items[0].get('title') or '').strip()

    poster, backdrop = artwork

    body_x = PADX + PW + GAP
    body_w = target_w - body_x - PADX
    tmp = Image.new('RGB', (10, 10))
    d0 = ImageDraw.Draw(tmp)
    title_lines = wrap_mixed(d0, title, f_title, f_thai, body_w, 2)

    info = []
    for key, lab in (('genres', '类型'), ('countries', '地区'),
                     ('languages', '语言'), ('release_date', '上映'),
                     ('rating', '评分'), ('runtime', '片长')):
        v = meta.get(key)
        if v:
            info.append((lab, f"{v} 分钟" if key == 'runtime' else str(v)))

    conta = str(items[0].get('conta') or meta.get('overview') or '').strip()
    # 剧情简介：最多 10 行（原 5 行显示不全），超出加省略号
    _conta_all = _wrap(d0, conta, f_body, target_w - PADX * 2) if conta else []
    conta_lines = _conta_all[:10]
    if len(_conta_all) > 10:
        conta_lines[-1] = conta_lines[-1].rstrip() + '…'

    blocks = []
    for entry in magnets:
        it = entry[0]
        nm = str(it.get('zname') or '')
        name_lines = _wrap(d0, nm, f_name, target_w - PADX * 2 - S(48))[:2]
        bits = []
        if it.get('zsize'):
            bits.append(f"大小 {it['zsize']}")
        if it.get('ezt'):
            try:
                bits.append(time.strftime('%Y-%m-%d', time.localtime(int(it['ezt']))))
            except Exception:
                pass
        res = resolution_of(it)
        if res:
            bits.append(res.replace(' x ', '×'))
        sub = subtitle_brief(it)
        if sub:
            bits.append(sub)
        blocks.append((name_lines, '　'.join(bits)))
    # 同一部片的其他版本/集数（用户要求 2026-12-26：短时间多版本合并一条消息，资源块编号顺延）
    for extra in (extra_items or []):
        if not (isinstance(extra, dict) and (extra.get('zname') or extra.get('zsize') or extra.get('ezt'))):
            continue
        nm = str(extra.get('zname') or '')
        name_lines = _wrap(d0, nm, f_name, target_w - PADX * 2 - S(48))[:2]
        bits = []
        if extra.get('zsize'):
            bits.append(f"大小 {extra['zsize']}")
        if extra.get('ezt'):
            try:
                bits.append(time.strftime('%Y-%m-%d', time.localtime(int(extra['ezt']))))
            except Exception:
                pass
        res = resolution_of(extra)
        if res:
            bits.append(res.replace(' x ', '×'))
        sub = subtitle_brief(extra)
        if sub:
            bits.append(sub)
        blocks.append((name_lines, '　'.join(bits)))

    # 高度
    head_h = max(PH, S(56) + len(title_lines) * S(52) + len(info) * S(46))
    H = PADY + head_h + S(22)
    if conta_lines:
        H += S(38) + len(conta_lines) * S(36) + S(28)
    H += S(6)
    for nl, bits in blocks:
        H += len(nl) * LINE_NAME + (LINE_NAME if bits else 0) + S(30)
    H += PADY

    # 背景：海报铺满 + 模糊 + 压暗
    bg_src = backdrop or poster
    if bg_src:
        bg = bg_src.copy()
        ratio = max(target_w / bg.width, H / bg.height)
        bg = bg.resize((max(1, int(bg.width * ratio)) + 1, max(1, int(bg.height * ratio)) + 1),
                       Image.LANCZOS)
        left = (bg.width - target_w) // 2
        top = (bg.height - H) // 2
        bg = bg.crop((left, top, left + target_w, top + H))
        bg = bg.filter(ImageFilter.GaussianBlur(S(3)))     # 只轻微柔化，保持清晰
        overlay = Image.new('RGB', (target_w, H), (6, 8, 12))
        img = Image.blend(bg, overlay, 0.52)
    else:
        img = Image.new('RGB', (target_w, H), (18, 20, 26))

    draw = ImageDraw.Draw(img)

    # 海报缩略图（带圆角边框）
    if poster:
        pim = poster.copy()
        pim.thumbnail((PW, PH))
        # 圆角遮罩
        rad = S(18)
        mask = Image.new('L', pim.size, 0)
        ImageDraw.Draw(mask).rounded_rectangle(
            [0, 0, pim.width - 1, pim.height - 1], radius=rad, fill=255)
        img.paste(pim, (PADX, PADY), mask)

    C_TITLE = (255, 255, 255)
    C_LAB = (205, 205, 214)
    C_VAL = (242, 242, 248)
    C_SEC = (255, 255, 255)
    C_BODY = (222, 222, 230)
    C_NAME = (240, 240, 246)
    C_META = (196, 196, 206)

    ty = PADY
    for line in title_lines:
        draw_mixed(draw, (body_x, ty), line, f_title, f_thai, C_TITLE)
        ty += S(52)
    ty += S(6)
    if info:
        avail = (PADY + PH) - ty
        lh = max(S(40), min(S(60), avail / max(1.0, len(info))))
        for lab, val in info:
            draw_mixed(draw, (body_x, ty), lab, f_lab, f_thai_lab, C_LAB)
            draw_mixed(draw, (body_x + S(86), ty), val, f_val, f_thai_lab, C_VAL)
            ty += lh

    y = PADY + head_h + S(22)
    if conta_lines:
        draw.text((PADX, y), '剧情简介', font=f_sec, fill=C_SEC)
        y += S(38)
        for line in conta_lines:
            draw.text((PADX, y), line, font=f_body, fill=C_BODY)
            y += S(36)
        y += S(22)

    draw.line([PADX, y, target_w - PADX, y], fill=(255, 255, 255, 40), width=1)
    y += S(26)

    for idx, (nl, bits) in enumerate(blocks, 1):
        draw.rounded_rectangle([PADX, y + S(3), PADX + S(34), y + S(3) + S(30)],
                               radius=S(8), fill=(255, 122, 69))
        draw.text((PADX + S(10), y + S(5)), str(idx), font=f_num, fill=(255, 255, 255))
        x2 = PADX + S(48)
        for line in nl:
            draw.text((x2, y), line, font=f_name, fill=C_NAME)
            y += LINE_NAME
        if bits:
            draw.text((x2, y), bits, font=f_meta, fill=C_META)
            y += LINE_NAME
        y += S(28)

    used = min(img.height, y + PADY - S(16))
    if used > S(400):
        img = img.crop((0, 0, target_w, used))
    img.save(out_path, format='JPEG', quality=90, optimize=True)
    return out_path
