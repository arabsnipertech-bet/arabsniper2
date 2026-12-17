"""Informational public copy and one shared 1080 × 1350 stadium design."""
from datetime import date
from multimarket_model import stamp

from .selection import ROME

SITE = 'https://arabsniperbet.com'
BOT = 'https://t.me/ArabSniperBot'
CHANNEL = 'https://t.me/arabsniper_signals'
FIXTURE_KINDS = frozenset(('best', 'studio'))
TEMPLATE_VERSION = 'stadium-information-v3'

ACADEMY = (
    ('Leggere un riscontro', 'Successo e ROI misurano cose diverse. Il successo conta gli esiti corretti tra le selezioni con un esito. Il ROI teorico rapporta il risultato netto alle unità imputate, a quota osservata.'),
    ('OCI e variazioni delle quote', 'L’OCI sintetizza ampiezza, persistenza e consenso dei movimenti di prezzo. Un calo indica una quota più bassa rispetto alla rilevazione precedente. Per interpretarlo servono orario, fonte e contesto della partita.'),
    ('Quota fair, probabilità e aggio', 'La quota fair corrisponde all’inverso della probabilità stimata. Per stimare l’aggio si sommano le probabilità implicite di tutti gli esiti comparabili presso lo stesso operatore e si sottrae il 100%.'),
    ('Lambda, Poisson e gol attesi', 'Lambda rappresenta il numero medio di gol attesi per un intervallo. La distribuzione di Poisson usa quel valore per stimare le probabilità dei diversi conteggi. Primo tempo e finale hanno intervalli distinti.'),
    ('Dallo snapshot all’esito', 'Mercato, quota e probabilità si leggono insieme all’ora dello snapshot. Il risultato osservato va confrontato con il mercato originale. Un mercato del primo tempo si chiude all’intervallo.'),
    ('Le tre categorie delle BEST', 'Probabile, Plausibile e Colpaccio corrispondono ai tre ruoli della triade. I livelli Blu, Gold e Platinum descrivono la qualificazione interna. Una categoria editoriale non rappresenta una certezza.'),
    ('Bilancio e limiti del modello', 'Una settimana con poche selezioni può avere risultati molto variabili. Confronta periodi con criteri omogenei e separa le selezioni pubblicate dalle analisi interne.'),
)
OUTCOMES = {'won': 'Corretta', 'lost': 'Errata', 'pending': 'In attesa', 'void': 'Rimborsata'}
COHORTS = {'public': 'Gratuite pubblicate', 'gold': 'Gold documentate', 'internal': 'Ricerca interna'}


def amount(value, digits=1):
    return '—' if value is None else f'{value:.{digits}f}'.replace('.', ',')


def italian_time(value):
    return stamp(value).astimezone(ROME).strftime('%d/%m · %H:%M')


def academy(day, report=None, week=()):
    weekday = day.weekday()
    title, body = ACADEMY[weekday]
    examples = (report or {}).get('examples', [])
    if weekday in (0, 4) and examples:
        row = examples[0]
        example = f"{row['match']} · {row['market']} a {amount(row['odd'], 2)} · {OUTCOMES[row['outcome']].lower()}."
    elif weekday == 6 and week:
        total = sum(item['cohorts']['public']['verified'] for item in week)
        won = sum(item['cohorts']['public']['won'] for item in week)
        example = f'Nei {len(week)} report certificati della settimana, {won} esiti corretti su {total} verificati per le gratuite.'
    else:
        example = ''
    return {'date': str(day), 'title': title, 'body': body, 'example': example}


def fixture_copy(view):
    """Open one real proposal; keep the next real proposals fully locked."""
    row = view['free']
    fields = [row['match'], row.get('league'), italian_time(row['kickoff'])]
    lines = ['🎯 Proposta gratuita aperta',
             ' · '.join(str(value) for value in fields if value)]
    if row.get('market'):
        odd = f" @ {amount(row.get('odd'), 2)}" if row.get('odd') is not None else ''
        lines.append(f"{row['market']}{odd}")
    for index, _preview in enumerate(view.get('previews', [])[:2], 1):
        lines.append(f'🔒 Proposta Gold {index} · partita e selezione riservate')
    lines.append('Calendario, aggiornamenti e risultati nelle schede Gold.')
    return lines



def campaign_active(day):
    return date(2026, 11, 12) <= day <= date(2026, 11, 18)


def gold_access(now, trial_ok):
    lines = [f"🔓 Dashboard Gold {SITE}/gold-dashboard-live.html"]
    if trial_ok and campaign_active(now.astimezone(ROME).date()):
        lines.append(f"🎁 7 giorni gratis dal 12 al 18/11, anche per chi ha già provato. "
                     f"Apri {BOT} e scrivi /prova in privato.")
        lines.append("🏷️ Rinnovo con il 10% di sconto nelle ultime 48 ore della prova per gli utenti idonei.")
    elif trial_ok:
        lines.append(f"🎁 Prova Gold 7 giorni · {BOT} · /prova in privato")
    else:
        lines.append(f"🎁 Verifica la disponibilità della prova · {BOT} · /prova in privato")
    return '\n'.join(lines)


def informational_gold_access(trial_ok):
    lines = [f'Dashboard Gold {SITE}/gold-dashboard-live.html']
    if trial_ok:
        lines.append('Prova gratuita di 7 giorni per chi non l’ha mai utilizzata.')
        lines.append('Una sola prova per email o account Telegram, senza carta, addebiti o rinnovo automatico.')
    else:
        lines.append('Verifica la disponibilità della prova gratuita nel bot.')
    lines.append(f'{BOT} · /prova in chat privata')
    return '\n'.join(lines)



def report_copy(view, *, compact=False):
    if 'triad_examples' in view:
        examples = view['triad_examples']
        lines = ['Esempi selezionati dalle schede Gold · verifica Auditor' if examples
                 else 'Bilancio verificato dall’Auditor']
        for row in examples:
            match, market = row['match'], row['market']
            if compact:
                match = match[:46].rstrip() + '…' if len(match) > 46 else match
                market = market[:46].rstrip() + '…' if len(market) > 46 else market
            halftime = f" (PT {row['halftime']})" if row.get('halftime') else ''
            study = ' · Studio' if row.get('study_only') else ''
            lines.append(f"{match} · {row['score']}{halftime}\n✓ {row['category']} · {market}{study}")
        summary = []
        for key, name in (('public', 'BEST gratuite'), ('gold', 'BEST Gold documentate'), ('internal', 'Ricerca')):
            value = view['cohorts'][key]
            decided = value['won'] + value['lost']
            summary.append(f"{name} {value['won']}/{decided}" if decided else f'{name} —')
        lines.append('Corrette su esiti definitivi\n' + ' · '.join(summary))
        recovered = view.get('recovered') or {}
        if recovered.get('pending'):
            count = recovered.get('pending_fixtures')
            lines.append(f'Bilancio in aggiornamento · partite in verifica {count}' if count
                         else 'Bilancio in aggiornamento · esiti in verifica')
        return lines

    lines = []
    for cohort, value in view['cohorts'].items():
        lines.append(
            f"{COHORTS[cohort]} · {value['verified']} verificati · {value['won']} C / {value['lost']} E · "
            f"{value['pending']} P / {value['void']} R\n"
            f"Successo {amount(value['hit_rate'])}% · Quota {amount(value['average_odd'], 2)} · "
            f"{amount(value['profit'], 2)} u · ROI {amount(value['roi'], 2)}%"
        )
    return lines


def live_copy(view):
    from .live_events import LABELS, copy

    score = f" · {view['home']}–{view['away']}" if 'home' in view else ''
    lines = [f"{view['match']} · {view['league']}", f"{italian_time(view['kickoff'])} · {view['status']}{score}"]
    if 'halftime' in view and view['status'] != 'Intervallo':
        home, away = view['halftime']
        lines.append(f'Parziale all’intervallo · {home}–{away}')
    if view.get('animation') == 'notice':
        lines.append(LABELS['notice'])
    lines.extend(copy(event) for event in view.get('events', ()))
    lines.append('Aggiornamenti dal risultato ufficiale.')
    return lines


def presentation(kind, view):
    if kind in FIXTURE_KINDS:
        return 'PROPOSTE GOLD', 'Una aperta, le altre in Gold', fixture_copy(view)
    if kind == 'agenda':
        return 'GOLD', 'Le partite di oggi in Gold', [
            f"🔒 {row['match']} · {row['league']} · {italian_time(row['kickoff'])}"
            for row in view['fixtures']
        ]
    if kind == 'report':
        return 'REPORT', 'Riscontri del ' + date.fromisoformat(view['date']).strftime('%d/%m'), report_copy(view)
    if kind == 'academy':
        return 'ACADEMY', view['title'], [view['body'], view.get('example', '')]
    if kind == 'live':
        return 'LIVE', view['match'], live_copy(view)[1:]
    return 'GOLD', 'Sette giorni in Gold', ['Esplora il cruscotto delle analisi.', 'Apri @ArabSniperBot e invia /prova.',
                                            'Accesso per 7 giorni, senza carta e senza rinnovo.']


def message(kind, view, marker, channel, *, now=None, trial_ok=False):
    label, title, lines = presentation(kind, view)
    if kind == 'report' and 'triad_examples' not in view:
        lines.extend(f"{OUTCOMES[r['outcome']]} · {r['match'][:45]} · {r['market'][:38]}"
                     for r in view['examples'])
    elif kind == 'live':
        lines = live_copy(view)[1:]
    heading = f'ArabSniperBet · {label}\n{title}'
    site = f'Dati completi {SITE}/#risultati' if kind == 'report' and 'triad_examples' in view else SITE
    footer = f'{site} · 18+ · Stime sperimentali\n{marker}'
    if kind == 'gold':
        footer = f'{BOT}\n{CHANNEL}\n{footer}'
    elif kind in FIXTURE_KINDS:
        footer = f'{informational_gold_access(trial_ok and now is not None)}\n18+ · Informazioni calcistiche\n{marker}'
    elif kind == 'agenda':
        footer = f'{gold_access(now, trial_ok and now is not None)}\n18+ · Stime sperimentali\n{marker}'
    elif kind == 'report' and now is not None:
        footer = f'{site}\n{gold_access(now, trial_ok)}\n18+ · Stime sperimentali\n{marker}'
    caption = '\n\n'.join([heading, *filter(None, lines), footer])
    if channel == 'telegram' and len(caption.encode('utf-16-le')) // 2 > 1024:
        if kind == 'report':
            if 'triad_examples' in view:
                lines = report_copy(view, compact=True)
            else:
                lines = [*report_copy(view), *(line[:70] for line in lines[3:])]
        caption = '\n\n'.join([heading, *filter(None, lines), footer])
        if len(caption.encode('utf-16-le')) // 2 > 1024:
            budget = 1024 - len((heading + footer).encode('utf-16-le')) // 2 - 8
            body = '\n\n'.join(filter(None, lines))
            body = body.encode('utf-16-le')[:budget * 2].decode('utf-16-le', errors='ignore').rstrip() + '…'
            caption = '\n\n'.join([heading, body, footer])
    return caption



def card(kind, view):
    from .stadium_cards import card as stadium_card

    return stadium_card(kind, view)
