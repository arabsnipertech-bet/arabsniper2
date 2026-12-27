"""Stadium cards for informational posts; all figures come from the supplied view."""
from datetime import date, datetime
from functools import lru_cache
from io import BytesIO
from math import cos, pi, sin
from pathlib import Path
import re
from zoneinfo import ZoneInfo

from PIL import Image, ImageDraw, ImageFilter, ImageFont, ImageOps

SIZE = (1080, 1350)
INFORMATIONAL_KINDS = frozenset(('gold', 'report', 'agenda', 'academy', 'live', 'best', 'studio'))
YELLOW = '#FFE000'
WHITE = '#F7FBFF'
CYAN = '#19D5FF'
MUTED = '#C4D9E9'
NAVY = '#031426'
ROME = ZoneInfo('Europe/Rome')
ASSET = Path(__file__).with_name('assets') / 'stadium-night.png'


@lru_cache(maxsize=96)
def font(size, style='regular'):
    names = {'regular': ('DejaVuSansCondensed.ttf', 'DejaVuSans.ttf'),
             'bold': ('DejaVuSansCondensed-Bold.ttf', 'DejaVuSans-Bold.ttf'),
             'headline': ('DejaVuSansCondensed-BoldOblique.ttf', 'DejaVuSans-Bold.ttf')}[style]
    for name in names:
        try:
            return ImageFont.truetype('/usr/share/fonts/truetype/dejavu/' + name, size)
        except OSError:
            continue
    raise OSError('DejaVu font not available: ' + ', '.join(names))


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


def agenda(canvas, view, *, title='CALENDARIO\nDEL GIORNO', subtitle='Le partite presenti nel cruscotto Gold'):
    canvas.heading(title, subtitle)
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


def fixture_information(canvas, view):
    row = view['free']
    previews = view.get('previews', [])[:2]
    if previews:
        at = datetime.fromisoformat(row['kickoff'].replace('Z', '+00:00')).astimezone(ROME)
        canvas.heading('PROPOSTE\nGOLD', 'Una aperta, le altre riservate')
        canvas.panel((58, 537, 1022, 789))
        canvas.text('🎯 PROPOSTA GRATUITA APERTA', (88, 560, 992, 605), 30, YELLOW, 'bold', 1, 'center')
        canvas.text(row['match'], (88, 612, 992, 700), 43, WHITE, 'bold', 2, 'center', minimum=28)
        detail = ' · '.join(str(value) for value in (
            row.get('league'), at.strftime('%d/%m · %H:%M'), row.get('market'),
            ('@ ' + f"{row['odd']:.2f}".replace('.', ',')) if row.get('odd') is not None else None) if value)
        canvas.text(detail, (88, 710, 992, 765), 27, MUTED, lines=2, align='center')
        for index, _preview in enumerate(previews):
            top = 812 + index * 158
            canvas.panel((58, top, 1022, top + 138))
            canvas.text(f'🔒 PROPOSTA GOLD {index + 1}', (88, top + 18, 992, top + 66),
                        34, YELLOW, 'bold', 1, 'center')
            canvas.text('Partita e selezione riservate', (88, top + 74, 992, top + 118),
                        28, MUTED, lines=1, align='center')
        return
    at = datetime.fromisoformat(row['kickoff'].replace('Z', '+00:00')).astimezone(ROME)
    canvas.heading('SCHEDE\nDEL GIORNO', row.get('league') or 'Informazioni sulla partita')
    canvas.panel((58, 537, 1022, 819))
    canvas.text(row['match'], (89, 567, 991, 699), 54, WHITE, 'bold', 2, 'center')
    canvas.badge('ORE ' + at.strftime('%H:%M'), (100, 715, 980, 797), size=45,
                 label=at.strftime('%d/%m/%Y') + ' · ORA ITALIANA')
    canvas.panel((58, 850, 1022, 1142))
    canvas.text('DATI NELLE SCHEDE', (91, 880, 989, 930), 36, YELLOW, 'bold', 1, 'center')
    canvas.text('Calendario e competizioni\nFase di gioco e aggiornamenti\nPunteggi e risultati',
                (91, 954, 989, 1115), 37, WHITE, lines=3, align='center')


def academy(canvas, view):
    canvas.heading(view.get('title', '').upper(), 'Guida alla lettura delle statistiche')
    canvas.panel((58, 537, 1022, 1007))
    canvas.text(view.get('body', ''), (94, 579, 986, 965), 39, WHITE, lines=10, minimum=28)
    canvas.text('Approfondisci i dati nel cruscotto Gold.', (85, 1051, 995, 1115),
                34, YELLOW, 'bold', 2, 'center')
    canvas.text('Stime sperimentali · contesto, orari e periodo di gioco contano.',
                (85, 1131, 995, 1180), 26, MUTED, lines=2, align='center')


def live(canvas, view):
    status = view['status']
    kickoff = datetime.fromisoformat(view['kickoff'].replace('Z', '+00:00')).astimezone(ROME)
    canvas.heading('RISULTATO\nFINALE' if status == 'Finale' else 'AGGIORNAMENTO\nPARTITA',
                   view['league'] + ' · ' + kickoff.strftime('%d/%m · %H:%M'))
    canvas.panel((58, 537, 1022, 977))
    canvas.text(view['match'], (91, 567, 989, 703), 54, WHITE, 'bold', 2, 'center', minimum=28)
    pair = [view.get('home'), view.get('away')]
    score = '–'.join(map(str, pair)) if all(type(n) is int and n >= 0 for n in pair) else '—'
    phase = 'Da iniziare' if status == 'Prematch' else status
    canvas.badge(score, (160, 726, 920, 894), size=100, label=phase.upper())
    half = view.get('halftime')
    if (isinstance(half, (list, tuple)) and len(half) == 2
            and all(type(n) is int and n >= 0 for n in half)):
        canvas.text('Intervallo PT · ' + '–'.join(map(str, half)), (91, 919, 989, 961),
                    31, WHITE, 'bold', 1, 'center')
    labels = {'goal': 'Gol', 'penalty': 'Rigore segnato', 'missed': 'Rigore sbagliato',
              'notice': 'Rettifica del punteggio'}
    events = [event for event in view.get('events', ()) if event.get('kind') in labels]
    for index, event in enumerate(events[-2:]):
        parts = [labels[event['kind']]]
        if event.get('team'):
            parts.append(event['team'])
        if type(event.get('elapsed')) is int and not event.get('observed'):
            extra = '+' + str(event['extra']) if event.get('extra') else ''
            parts.append(str(event['elapsed']) + extra + '′')
        top = 1001 + index * 73
        canvas.text(' · '.join(parts), (82, top, 998, top + 67), 28, WHITE, lines=2, align='center')
    if not events:
        canvas.text('Orari, fase di gioco e punteggi della partita.', (82, 1020, 998, 1100),
                    30, MUTED, lines=2, align='center')
    if view.get('observed_at'):
        observed = datetime.fromisoformat(view['observed_at'].replace('Z', '+00:00')).astimezone(ROME)
        canvas.draw.rounded_rectangle((82, 1147, 998, 1201), 13, fill=NAVY)
        canvas.text('Aggiornamento · ' + observed.strftime('%d/%m/%Y · %H:%M') + ' · ora italiana',
                    (82, 1160, 998, 1195), 22, MUTED, lines=1, align='center')


MOTION_LABELS = {
    'goal': ('GOOOL!', 'Il punteggio si aggiorna'),
    'penalty': ('RIGORE\nSEGNATO', 'Evento della partita'),
    'missed': ('RIGORE\nSBAGLIATO', 'Nessun gol assegnato'),
    'notice': ('RETTIFICA\nDEL PUNTEGGIO', 'Aggiornamento dei dati della partita'),
}


@lru_cache(maxsize=8)
def motion_background(kind, badge):
    title, subtitle = MOTION_LABELS[kind]
    canvas = Canvas()
    canvas.heading(title, 'Aggiornamento della partita')
    canvas.panel((58, 537, 1022, 1133))
    canvas.text('EVENTO DELLA PARTITA', (91, 568, 989, 617), 31, YELLOW, 'bold', 1, 'center')
    canvas.badge(badge, (111, 831, 969, 978), size=56, label='PUNTEGGIO E FASE')
    canvas.text(subtitle, (89, 1030, 991, 1100), 31, WHITE, 'bold', 2, 'center')
    canvas.footer('18+ · Aggiornamenti calcistici')
    return canvas.image.convert('RGB')


def animation(kind, badge):
    """Use the same stadium layout for confirmed match events, without forecast data."""
    if kind not in MOTION_LABELS:
        raise ValueError('Unsupported match-event animation')
    base = motion_background(kind, badge)
    frames = []
    for index in range(16):
        image = base.copy()
        draw = ImageDraw.Draw(image)
        phase = 2 * pi * index / 16
        radius = 90 + round(6 * sin(phase))
        draw.ellipse((540-radius, 710-radius, 540+radius, 710+radius), outline=CYAN, width=5)
        if kind in ('notice', 'missed'):
            color = YELLOW if kind == 'notice' else '#FF637D'
            draw.line((510, 679, 570, 741), fill=color, width=13)
            draw.line((570, 679, 510, 741), fill=color, width=13)
        else:
            x, y = 540 + round(17 * sin(phase)), 710 - round(9 * cos(phase))
            draw.ellipse((x-50, y-50, x+50, y+50), fill=WHITE, outline=CYAN, width=3)
            draw.polygon([(x+22*cos(2*pi*i/5-pi/2), y+22*sin(2*pi*i/5-pi/2))
                          for i in range(5)], fill=NAVY)
        frames.append(image)
    palette = frames[0].quantize(colors=128)
    indexed = [frame.quantize(palette=palette, dither=Image.Dither.NONE) for frame in frames]
    output = BytesIO()
    indexed[0].save(output, 'GIF', save_all=True, append_images=indexed[1:],
                    duration=120, loop=0, optimize=True)
    return output.getvalue()


def card(kind, view):
    if kind not in INFORMATIONAL_KINDS:
        raise ValueError('Unsupported informational card kind')
    canvas = Canvas()
    {'gold': gold, 'report': report, 'agenda': agenda, 'academy': academy, 'live': live,
     'best': fixture_information, 'studio': fixture_information}[kind](canvas, view)
    canvas.footer()
    return canvas.jpeg()
