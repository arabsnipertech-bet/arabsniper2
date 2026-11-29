"""Stadium cards for informational posts; all figures come from the supplied view."""
from datetime import date, datetime
from functools import lru_cache
from io import BytesIO
from pathlib import Path
import re
from zoneinfo import ZoneInfo

from PIL import Image, ImageDraw, ImageFilter, ImageFont, ImageOps

SIZE = (1080, 1350)
INFORMATIONAL_KINDS = frozenset(('gold', 'report', 'agenda', 'academy'))
YELLOW = '#FFE000'
WHITE = '#F7FBFF'
CYAN = '#19D5FF'
MUTED = '#C4D9E9'
NAVY = '#031426'
ROME = ZoneInfo('Europe/Rome')
ASSET = Path(__file__).with_name('assets') / 'stadium-night.png'


@lru_cache(maxsize=96)
def font(size, style='regular'):
    name = {'regular': 'DejaVuSansCondensed.ttf', 'bold': 'DejaVuSansCondensed-Bold.ttf',
            'headline': 'DejaVuSansCondensed-BoldOblique.ttf'}[style]
    return ImageFont.truetype('/usr/share/fonts/truetype/dejavu/' + name, size)


def wrap(draw, text, face, width):
    lines = []
    for paragraph in str(text).splitlines():
        line = ''
        for word in paragraph.split():
            # An unusually long unbroken label must still respect the panel edge.
            pieces = []
            while draw.textlength(word, font=face) > width:
                end = len(word) - 1
                while end > 1 and draw.textlength(word[:end], font=face) > width:
                    end -= 1
                pieces.append(word[:end])
                word = word[end:]
            pieces.append(word)
            for piece in pieces:
                candidate = (line + ' ' + piece).strip()
                if line and draw.textlength(candidate, font=face) > width:
                    lines.append(line)
                    line = piece
                else:
                    line = candidate
        if line:
            lines.append(line)
    return lines


class Canvas:
    def __init__(self):
        with Image.open(ASSET) as source:
            self.image = ImageOps.fit(source.convert('RGB'), SIZE, Image.Resampling.LANCZOS).convert('RGBA')
        self.draw = ImageDraw.Draw(self.image)

    def text(self, value, box, size=40, color=WHITE, style='regular', lines=2, align='left', minimum=22):
        x, y, right, bottom = box
        width, height = right - x, bottom - y
        for point in range(size, minimum - 1, -1):
            face = font(point, style)
            rows = wrap(self.draw, value, face, width)
            step = round(point * 1.23)
            if len(rows) <= lines and len(rows) * step <= height:
                break
        limit = min(lines, max(1, height // step))
        if len(rows) > limit:
            rows = rows[:limit]
            tail = rows[-1].rstrip()
            while tail and self.draw.textlength(tail + '…', font=face) > width:
                tail = tail[:-1]
            rows[-1] = tail + '…'
        for row in rows:
            offset = (width - self.draw.textlength(row, font=face)) / 2 if align == 'center' else 0
            self.draw.text((x + offset, y), row, font=face, fill=color, anchor='lt')
            y += step
        return y

    def panel(self, box, color=CYAN):
        glow = Image.new('RGBA', SIZE)
        ImageDraw.Draw(glow).rounded_rectangle(box, 28, outline=color, width=8)
        self.image.alpha_composite(glow.filter(ImageFilter.GaussianBlur(10)))
        self.draw = ImageDraw.Draw(self.image)
        self.draw.rounded_rectangle(box, 28, fill='#061F39', outline=color, width=3)

    def badge(self, value, box, size=62, label=None):
        x, y, right, bottom = box
        self.draw.polygon([(x + 14, y), (right, y), (right - 14, bottom), (x, bottom)],
                          fill=YELLOW)
        if label:
            self.text(label, (x + 12, y + 12, right - 12, y + 43), 22, NAVY, 'bold', 1, 'center')
            y += 38
        self.text(value, (x + 16, y + 8, right - 16, bottom - 6), size, NAVY, 'headline', 1, 'center')

    def heading(self, title, subtitle):
        # A simple target mark and exact typeset wordmark keep the brand readable.
        self.draw.ellipse((69, 70, 169, 170), outline=YELLOW, width=5)
        self.draw.ellipse((88, 89, 150, 151), outline=YELLOW, width=3)
        self.draw.line((119, 52, 119, 96), fill=YELLOW, width=5)
        self.draw.line((119, 145, 119, 186), fill=YELLOW, width=5)
        self.draw.line((51, 120, 94, 120), fill=YELLOW, width=5)
        self.draw.line((145, 120, 187, 120), fill=YELLOW, width=5)
        face = font(84, 'headline')
        self.draw.text((211, 70), 'ArabSniper', font=face, fill=WHITE, anchor='lt')
        end = 211 + self.draw.textlength('ArabSniper', font=face)
        self.draw.text((end + 2, 70), 'Bet', font=face, fill=YELLOW, anchor='lt')
        self.draw.line((214, 166, 989, 166), fill=YELLOW, width=4)
        self.text('STATISTICHE · ANALISI · RISULTATI', (180, 192, 1008, 228),
                  29, WHITE, 'bold', 1, 'center')
        self.draw.polygon([(87, 265), (1023, 246), (983, 426), (54, 443)], fill=YELLOW)
        self.text(title, (99, 278, 978, 414), 66, NAVY, 'headline', 2, 'center', minimum=32)
        self.text(subtitle, (70, 465, 1010, 507), 29, MUTED, 'bold', 1, 'center')

    def footer(self, note='18+ · Software di analisi calcistica'):
        self.draw.line((71, 1229, 245, 1229), fill=YELLOW, width=4)
        self.draw.line((835, 1229, 1009, 1229), fill=YELLOW, width=4)
        self.text('ArabSniperBet.com', (170, 1207, 910, 1266), 48, WHITE, 'headline', 1, 'center')
        self.text(note, (70, 1285, 1010, 1320), 22, WHITE, 'regular', 1, 'center')

    def jpeg(self):
        output = BytesIO()
        self.image.convert('RGB').save(output, 'JPEG', quality=92, optimize=True)
        return output.getvalue()


def day_label(value):
    try:
        return date.fromisoformat(value).strftime('%d/%m/%Y')
    except (TypeError, ValueError):
        return ''


def gold(canvas, view):
    canvas.heading('SCOPRI LA\nPAGINA GOLD', 'Il cruscotto delle analisi calcistiche')
    canvas.panel((58, 537, 1022, 701))
    canvas.text('STATISTICHE E AGGIORNAMENTI', (89, 566, 991, 610), 36, YELLOW, 'bold', 1)
    canvas.text('Esplora i dati e segui i risultati\nnella pagina Gold.', (89, 622, 991, 689), 30, lines=2)
    canvas.panel((58, 731, 1022, 1040), YELLOW)
    canvas.badge('7 GIORNI GRATIS', (93, 754, 987, 840), size=60)
    canvas.text('Apri @ArabSniperBot', (88, 864, 992, 923), 48, WHITE, 'bold', 1, 'center')
    canvas.text('Premi Avvia o scrivi /prova\nInvia e conferma la tua email',
                (88, 937, 992, 1020), 31, WHITE, lines=2, align='center')
    canvas.text('Una sola prova per email o account Telegram, se non già utilizzata.\n'
                'Nessuna carta, nessun addebito e nessun rinnovo automatico.',
                (75, 1072, 1005, 1157), 26, MUTED, lines=3, align='center')


def score_rows(view):
    result, seen = [], set()
    for row in view.get('triad_examples', ()):
        match, score = row.get('match'), row.get('score')
        if not match or not isinstance(score, str) or not re.fullmatch(r'\d+\s*[–—−-]\s*\d+', score):
            continue
        if match not in seen:
            seen.add(match)
            result.append(row)
    return result


def statistics(canvas, view, top, height):
    canvas.panel((58, top, 1022, top + height))
    canvas.text('BILANCIO DELLE ANALISI', (86, top + 22, 990, top + 65), 32, YELLOW, 'bold', 1)
    columns = ((591, 721, 'CORRETTE'), (729, 849, 'ERRATE'), (857, 999, 'IN ATTESA'))
    for left, right, label in columns:
        canvas.text(label, (left, top + 75, right, top + 104), 20, MUTED, 'bold', 1, 'center', minimum=18)
    cohorts = view.get('cohorts') or {}
    names = (('public', 'Gratuite pubblicate'), ('gold', 'Gold documentate'), ('internal', 'Ricerca interna'))
    step = (height - 149) // 3
    for index, (key, label) in enumerate(names):
        y = top + 116 + index * step
        row = cohorts.get(key) or {}
        canvas.text(label, (88, y, 558, y + step - 5), 30, WHITE, 'bold', 2)
        for (left, right, _), name in zip(columns, ('won', 'lost', 'pending')):
            value = row.get(name)
            value = str(value) if type(value) is int and value >= 0 else '—'
            canvas.text(value, (left, y, right, y + step - 5), 36, WHITE, 'bold', 1, 'center')
    void = []
    for key, label in names:
        count = (cohorts.get(key) or {}).get('void')
        if type(count) is int and count > 0:
            void.append(f'{label}: {count}')
    note = 'Nulle · ' + ' / '.join(void) if void else 'Gruppi distinti · nessuna somma tra i gruppi'
    canvas.text(note, (88, top + height - 34, 994, top + height - 7), 20, MUTED, lines=1, minimum=18)


def report(canvas, view):
    canvas.heading('STATISTICHE\nE RISULTATI', 'Riscontri del ' + day_label(view.get('date')) + ' · Auditor')
    examples = score_rows(view)
    if examples:
        for index, row in enumerate(examples[:2]):
            top = 533 + index * 183
            canvas.panel((58, top, 1022, top + 163))
            canvas.text(row['match'], (88, top + 23, 746, top + 106), 40, WHITE, 'bold', 2, minimum=26)
            halftime = row.get('halftime')
            meta = 'Intervallo PT ' + str(halftime) if halftime else 'Risultato finale · FT'
            canvas.text(meta, (88, top + 119, 741, top + 152), 25, MUTED, lines=1)
            canvas.badge(row['score'], (774, top + 22, 994, top + 141), 64, label='FINALE FT')
        note_top = 533 + min(2, len(examples)) * 183
        canvas.text('Esempi selezionati · bilancio completo sotto', (71, note_top, 1009, note_top + 30),
                    22, MUTED, lines=1, align='center')
        top = note_top + 41
        statistics(canvas, view, top, 1175 - top)
    else:
        statistics(canvas, view, 537, 504)
        canvas.text('Esiti corretti, errati e in attesa dal report disponibile.\n'
                    'Un singolo caso non dimostra un tasso di successo.',
                    (82, 1074, 998, 1159), 27, MUTED, lines=3, align='center')
    if (view.get('recovered') or {}).get('pending'):
        canvas.text('Bilancio in aggiornamento · esiti in verifica', (75, 1182, 1005, 1207),
                    20, MUTED, lines=1, align='center', minimum=18)


def agenda(canvas, view):
    canvas.heading('CALENDARIO\nDEL GIORNO', 'Le partite presenti nel cruscotto Gold')
    fixtures = view.get('fixtures') or []
    for index, row in enumerate(fixtures[:3]):
        top = 537 + index * 180
        canvas.panel((58, top, 1022, top + 159))
        canvas.text(row.get('league', ''), (88, top + 17, 746, top + 50), 24, MUTED, lines=1)
        canvas.text(row.get('match', ''), (88, top + 57, 746, top + 144), 39, WHITE, 'bold', 2, minimum=26)
        at = datetime.fromisoformat(row['kickoff'].replace('Z', '+00:00')).astimezone(ROME)
        canvas.badge(at.strftime('%H:%M'), (773, top + 20, 995, top + 141), 49,
                     label=at.strftime('%d/%m') + ' · ROMA')
    if len(fixtures) > 3:
        canvas.text(f'Altre {len(fixtures) - 3} partite nella pagina Gold', (80, 1084, 1000, 1123),
                    27, MUTED, lines=1, align='center')
    canvas.text('Apri Gold · ArabSniperBet.com', (80, 1136, 1000, 1180),
                32, YELLOW, 'bold', 1, 'center')


def academy(canvas, view):
    canvas.heading(view.get('title', '').upper(), 'Guida alla lettura delle statistiche')
    canvas.panel((58, 537, 1022, 1007))
    canvas.text(view.get('body', ''), (94, 579, 986, 965), 39, WHITE, lines=10, minimum=28)
    canvas.text('Approfondisci i dati nel cruscotto Gold.', (85, 1051, 995, 1115),
                34, YELLOW, 'bold', 2, 'center')
    canvas.text('Stime sperimentali · contesto, orari e periodo di gioco contano.',
                (85, 1131, 995, 1180), 26, MUTED, lines=2, align='center')


def card(kind, view):
    if kind not in INFORMATIONAL_KINDS:
        raise ValueError('Unsupported informational card kind')
    canvas = Canvas()
    {'gold': gold, 'report': report, 'agenda': agenda, 'academy': academy}[kind](canvas, view)
    canvas.footer()
    return canvas.jpeg()
