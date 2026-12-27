"""Strict senior competition scope, separate from statistical confidence.

European lower tiers require an explicit quality exception.
Group labels are country-scoped. Unknown domestic leagues fail closed.
Domestic cups are admitted only where explicitly requested. Romania is allowed.
"""
from collections import Counter
import json
import re
import unicodedata

SCOPE_ID = 'gold-senior-whitelist-v2.4'
SCOPE_DESCRIPTION = 'Lista seria 17/12/2026: pulizia minori, Blocco A aperto, Blocco B chiuso in attesa sonda quote.'


def norm(value):
    text = ''.join(c for c in unicodedata.normalize('NFKD', str(value or '').lower())
                   if not unicodedata.combining(c))
    return ' '.join(re.sub(r'[^a-z0-9]+', ' ', text).split())


TOP = {
    'austria': ('Bundesliga',), 'azerbaijan': ('Premyer Liqa', 'Premier League'),
    'bulgaria': ('First League',), 'croatia': ('HNL', '1. HNL'),
    'denmark': ('Superliga',), 'finland': ('Veikkausliiga',), 'france': ('Ligue 1',),
    'germany': ('Bundesliga',), 'england': ('Premier League',),
    'ireland': ('Premier Division',), 'northern ireland': ('Premiership',),
    'italy': ('Serie A',), 'kazakhstan': ('Premier League',), 'norway': ('Eliteserien',),
    'netherlands': ('Eredivisie',), 'poland': ('Ekstraklasa',), 'portugal': ('Primeira Liga',),
    'czech republic': ('Czech Liga', 'First League'), 'romania': ('Liga I', 'Liga 1', 'Superliga'),
    'scotland': ('Premiership',), 'serbia': ('Super Liga',), 'slovakia': ('Super Liga',),
    'spain': ('La Liga', 'Primera Division'), 'sweden': ('Allsvenskan',),
    'switzerland': ('Super League',), 'turkey': ('Super Lig',), 'ukraine': ('Premier League',),
    'australia': ('A-League', 'A-League Men'), 'china': ('Super League',),
    'south korea': ('K League 1',), 'japan': ('J1 League',),
    'argentina': ('Liga Profesional Argentina', 'Primera Division'),
    'bolivia': ('Primera Division',), 'brazil': ('Serie A',), 'chile': ('Primera Division',),
    'colombia': ('Primera A',), 'mexico': ('Liga MX',),
    'paraguay': ('Division Profesional', 'Division Profesional - Apertura', 'Division Profesional - Clausura'),
    'peru': ('Primera Division', 'Liga 1'), 'usa': ('Major League Soccer', 'MLS'),
    'uruguay': ('Primera Division', 'Primera Division - Apertura', 'Primera Division - Clausura'),
    'venezuela': ('Primera Division',),
    'belgium': ('Pro League', 'Jupiler Pro League', 'First Division A'),
    'hungary': ('NB I',), 'israel': ('Premier League', 'Ligat Haal', "Ligat Ha'al"),
    'qatar': ('Stars League', 'Qatar Stars League'),
    'slovenia': ('PrvaLiga', 'Prva Liga', '1. SNL'), 'wales': ('Cymru Premier',),
    'cyprus': ('First Division',),
}
# Country-scoped aliases, never a substring/prefix rule. Provider spellings were
# checked against https://www.api-football.com/coverage on 2026-10-27.
# A permitted competition still needs provider fixtures: this is not a claim of
# API coverage, available odds, or eligibility for a Gold signal.
SECOND = {
    'austria': ('2. Liga',), 'azerbaijan': ('Birinci Dasta', 'I Liqa', 'First Division'),
    'bulgaria': ('Second League',), 'croatia': ('First NL', '1. NL', '2. HNL'),
    'denmark': ('1. Division', '1st Division'), 'finland': ('Ykkosliiga',),
    'france': ('Ligue 2',), 'germany': ('2. Bundesliga',), 'england': ('Championship',),
    'ireland': ('First Division',), 'northern ireland': ('Championship',),
    'italy': ('Serie B',), 'kazakhstan': ('1. Division', 'First Division'),
    'norway': ('1. Division', 'OBOS-ligaen'), 'netherlands': ('Eerste Divisie',),
    'poland': ('I Liga',), 'portugal': ('Segunda Liga', 'Liga Portugal 2'),
    'czech republic': ('FNL', '2. Liga'), 'romania': ('Liga II', 'Liga 2'),
    'scotland': ('Championship',), 'serbia': ('Prva Liga',), 'slovakia': ('2. Liga',),
    'spain': ('Segunda Division', 'La Liga 2'), 'sweden': ('Superettan',),
    'switzerland': ('Challenge League',), 'turkey': ('1. Lig',), 'ukraine': ('Persha Liga',),
    # NPL state leagues remain the second tier alongside the national tournament.
    'australia': ('Australian Championship', 'Capital Territory NPL', 'ACT Premier League',
                  'New South Wales NPL', 'Northern NSW NPL', 'Northern Territory Premier League',
                  'Queensland NPL', 'South Australia NPL', 'Tasmania NPL', 'Victoria NPL',
                  'Western Australia NPL'), 'china': ('League One',),
    'south korea': ('K League 2',), 'japan': ('J2 League',),
    'argentina': ('Primera Nacional',), 'bolivia': ('Nacional B', 'Copa Simon Bolivar'),
    'brazil': ('Serie B',), 'chile': ('Primera B',), 'colombia': ('Primera B',),
    'mexico': ('Liga de Expansion MX',), 'paraguay': ('Division Intermedia',),
    'peru': ('Segunda Division', 'Liga 2'), 'usa': ('USL Championship',),
    'uruguay': ('Segunda Division',), 'venezuela': ('Segunda Division',),
    'belgium': ('Challenger Pro League',), 'hungary': ('NB II',),
    'israel': ('Liga Leumit',), 'qatar': ('Second Division',),
    'slovenia': ('2. SNL',), 'wales': ('Cymru North', 'Cymru South'),
    'cyprus': ('Second Division',),
}
THIRD = {
    'austria': ('Regionalliga - Mitte', 'Regionalliga - Ost', 'Regionalliga - West',
                'Regionalliga - Salzburg', 'Regionalliga - Tirol',
                'Regionalliga - North', 'Regionalliga - South'),
    'azerbaijan': ('II Liqa', 'Second League'),
    'bulgaria': tuple('Third League - '+region for region in
                      ('Northeast', 'Northwest', 'Southeast', 'Southwest')),
    'croatia': ('Second NL', '2. NL'),
    'denmark': ('2. Division', '2nd Division', '2nd Division - Group 1', '2nd Division - Group 2'),
    'finland': ('Ykkonen',), 'france': ('National', 'Championnat National', 'Ligue 3'),
    'germany': ('3. Liga',), 'england': ('League One',),
    'ireland': ('FAI National League', 'National League'),
    'northern ireland': ('Premier Intermediate League',),
    'italy': ('Serie C', 'Serie C - Girone A', 'Serie C - Girone B', 'Serie C - Girone C',
              'Serie C - Promotion - Play-offs', 'Serie C - Relegation - Play-offs'),
    'kazakhstan': ('2. Division', 'Second Division', 'Second League'),
    'norway': ('2. Division', '2. Division - Group 1', '2. Division - Group 2', '2. Division - Play-offs'),
    'netherlands': ('Tweede Divisie',), 'poland': ('II Liga', 'II Liga - East', 'II Liga - West'),
    'portugal': ('Liga 3',),
    'czech republic': ('3. liga - CFL A', '3. liga - CFL B', '3. liga - MSFL', '3. liga - Promotion Play-off'),
    'romania': ('Liga III', 'Liga 3', 'Liga III - Play-offs') + tuple('Liga III - Serie '+str(i) for i in range(1, 11)),
    'scotland': ('League One',),
    'serbia': tuple('Srpska Liga - '+region for region in ('Belgrade', 'East', 'Vojvodina', 'West')),
    'slovakia': ('3. Liga', '3. liga - Bratislava', '3. liga - Center', '3. liga - East',
                 '3. liga - West', '3. liga - Play-offs'),
    'spain': ('Primera Division RFEF', 'Primera Federacion', 'Primera Division RFEF - Play Offs')
             + tuple('Primera Division RFEF - Group '+str(i) for i in range(1, 6)),
    'sweden': ('Ettan', 'Ettan - Norra', 'Ettan - Sodra', 'Ettan - Relegation Round'),
    'switzerland': ('1. Liga Promotion', 'Promotion League'),
    'turkey': ('2. Lig', '2. Lig - White', '2. Lig - Red'),
    'ukraine': ('Druha Liga', 'Druha Liga - Group A', 'Druha Liga - Group B'),
    'australia': ('Capital Territory NPL 2', 'New South Wales NPL 2', 'NNSW League 1',
                  'Queensland Premier League', 'South Australia State League 1',
                  'Tasmania Northern Championship', 'Tasmania Southern Championship',
                  'Victoria NPL 2', 'Victoria Premier League 1', 'Western Australia State League 1'),
    'china': ('League Two',), 'south korea': ('K3 League',), 'japan': ('J3 League', 'J2/J3 League'),
    'argentina': ('Primera B Metropolitana', 'Torneo Federal A', 'Federal A'),
    'bolivia': ('Primera A',), 'brazil': ('Serie C',), 'chile': ('Segunda Division',),
    'colombia': ('Primera C',),
    'mexico': ('Liga Premier Serie A', 'Liga Premier Serie B', 'Primera Premier'),
    'paraguay': ('Primera B', 'Primera B Nacional'), 'peru': ('Liga 3',),
    'usa': ('USL League One', 'NISA', 'MLS Next Pro'),
    'uruguay': ('Primera Division Amateur', 'Primera Divisional C'),
    'venezuela': ('Tercera Division',),
    'belgium': ('National Division 1', 'Eerste Nationale', 'First Amateur Division'),
    'hungary': ('NB III', 'NB III - Northeast', 'NB III - Northwest', 'NB III - Southeast', 'NB III - Southwest'),
    'israel': ('Liga Alef',), 'qatar': ('Third Division',),
    'slovenia': ('3. SNL',), 'wales': ('Ardal Leagues',), 'cyprus': ('Third Division',),
}

# The historical tier catalogue above also identifies old saved fixtures during migration.
EUROPEAN = frozenset(('austria','azerbaijan','bulgaria','croatia','denmark','finland','france',
    'germany','england','ireland','northern ireland','italy','kazakhstan','norway','netherlands',
    'poland','portugal','czech republic','romania','scotland','serbia','slovakia','spain','sweden',
    'switzerland','turkey','ukraine','belgium','hungary','israel','slovenia','wales','cyprus'))
QUALITY_THIRDS = frozenset(('italy', 'england', 'germany', 'brazil', 'japan', 'australia'))
# Bruno 17/12/2026: only-first countries and weak seconds stay closed even
# though the historical catalogue above still identifies their fixtures.
BLOCKED_SECOND = frozenset(('mexico','uruguay','paraguay','bolivia','venezuela','china',
    'serbia','azerbaijan','kazakhstan','northern ireland','ukraine','slovakia',
    'hungary','israel','qatar','slovenia','wales','cyprus'))
# Third tiers admitted by name: Italy A/B/C scale, England, Germany 3. Liga,
# Brazil Serie C, Japan J3 (Japan kept whole), Australia NPL minors (kept whole).
QUALITY_THIRD_NAMES = {
    'italy': None, 'australia': None,  # whole catalogue entry admitted
    'england': ('League One',), 'germany': ('3. Liga',),
    'brazil': ('Serie C',), 'japan': ('J3 League', 'J2/J3 League'),
}
FOURTH = {'england': ('League Two', 'EFL League Two', 'English League Two',
                      'Sky Bet League Two', 'Football League Two')}
FIFTH = {'england': ('National League', 'English National League', 'Vanarama National League')}
# These whole-token families are blocked before admission. Unknown lower levels
# already fail the exact positive catalogue, including future group numbers.
BLOCKED_FAMILIES = {
    'ukraine': ('Persha Liga','Persha Liha','Druha Liga','Druha Liha'),
    'poland': ('II Liga','2 Liga','III Liga','IV Liga'),
    'norway': ('2 Division','2 Divisjon','PostNord-ligaen','3 Division','3 Divisjon'),
    'slovakia': ('2 Liga','II Liga','3 Liga','III Liga'),
    'bulgaria': ('Third League','3rd League','Treta Liga'),
    'czech republic': ('3 Liga','CFL','MSFL'),
    'austria': ('Regionalliga',),
    'romania': ('Liga III','Liga 3'),
}

CUPS = {
    'austria': ('Cup', 'OFB Cup'), 'azerbaijan': ('Cup',), 'bulgaria': ('Cup', 'Super Cup'),
    'croatia': ('Cup', 'Super Cup'), 'denmark': ('DBU Pokalen',),
    'finland': ('Suomen Cup', 'League Cup'), 'france': ('Coupe de France', 'Trophee des Champions'),
    'germany': ('DFB Pokal', 'Super Cup'), 'england': ('FA Cup', 'League Cup', 'Community Shield'),
    'ireland': ('FAI Cup', 'League Cup', 'Super Cup'),
    'northern ireland': ('Irish Cup', 'League Cup', 'Charity Shield'),
    'italy': ('Coppa Italia', 'Super Cup', 'Supercoppa Italiana'),
    'kazakhstan': ('Cup', 'League Cup', 'Super Cup'), 'norway': ('NM Cupen', 'Super Cup'),
    'netherlands': ('KNVB Beker', 'Super Cup'), 'poland': ('Cup', 'Super Cup'),
    'portugal': ('Taca de Portugal', 'Taca da Liga', 'Super Cup'),
    'czech republic': ('Cup',), 'romania': ('Cupa Romaniei', 'Supercupa'),
    'scotland': ('FA Cup', 'Scottish Cup', 'League Cup'), 'serbia': ('Cup',),
    'slovakia': ('Cup',), 'spain': ('Copa del Rey', 'Super Cup'),
    'sweden': ('Svenska Cupen',), 'switzerland': ('Schweizer Cup',),
    'turkey': ('Cup', 'Super Cup', 'Türkiye Kupası', 'Turkiye Kupasi'), 'ukraine': ('Cup', 'Super Cup'),
    'china': ('FA Cup', 'Super Cup'), 'japan': ('Emperor Cup', "Emperor's Cup", 'Emperors Cup', 'J-League Cup', 'Super Cup'),
    'belgium': ('Cup', 'Belgian Cup', 'Super Cup'), 'hungary': ('Magyar Kupa', 'Cup'),
    'israel': ('State Cup', 'Toto Cup', 'Super Cup'), 'qatar': ('Emir Cup', 'Qatar Cup', 'QSL Cup'),
    'slovenia': ('Cup', 'Slovenian Cup'), 'wales': ('Welsh Cup', 'League Cup'),
    'cyprus': ('Cup', 'Cyprus Cup'),
}
# Bruno 17/12/2026: national/League cups only for major European leagues,
# plus cups with real fixture/odds feedback (Romania, Japan kept whole).
# Super Cups and minor League Cups are closed.
ALLOWED_CUPS = {
    'england': ('FA Cup', 'League Cup'), 'italy': ('Coppa Italia',),
    'germany': ('DFB Pokal',), 'spain': ('Copa del Rey',),
    'france': ('Coupe de France',), 'netherlands': ('KNVB Beker',),
    'portugal': ('Taca de Portugal',), 'scotland': ('FA Cup', 'Scottish Cup', 'League Cup'),
    'belgium': ('Cup', 'Belgian Cup'), 'turkey': ('Cup', 'Türkiye Kupası', 'Turkiye Kupasi'),
    'romania': ('Cupa Romaniei',),
    'japan': ('Emperor Cup', "Emperor's Cup", 'Emperors Cup', 'J-League Cup'),
}
RETIRED_BROWSER = {'argentina': ['federal a', 'primera b metropolitana', 'torneo federal a'], 'austria': ['ofb cup', 'regionalliga', 'regionalliga mitte', 'regionalliga north', 'regionalliga ost', 'regionalliga salzburg', 'regionalliga south', 'regionalliga tirol', 'regionalliga west'], 'azerbaijan': ['birinci dasta', 'i liqa', 'ii liqa', 'second league'], 'belgium': ['eerste nationale', 'first amateur division', 'national division 1', 'super cup'], 'bolivia': ['copa simon bolivar', 'nacional b'], 'bulgaria': ['3rd league', 'super cup', 'third league', 'third league northeast', 'third league northwest', 'third league southeast', 'third league southwest', 'treta liga'], 'china': ['fa cup', 'league one', 'league two', 'super cup'], 'colombia': ['primera c'], 'croatia': ['2 nl', 'second nl', 'super cup'], 'cyprus': ['cyprus cup', 'third division'], 'czech republic': ['3 liga', '3 liga cfl a', '3 liga cfl b', '3 liga msfl', '3 liga promotion play off', 'cfl', 'msfl'], 'denmark': ['2 division', '2nd division', '2nd division group 1', '2nd division group 2', 'dbu pokalen'], 'england': ['community shield'], 'finland': ['suomen cup', 'ykkonen'], 'france': ['championnat national', 'ligue 3', 'national', 'trophee des champions'], 'germany': ['super cup'], 'hungary': ['magyar kupa', 'nb ii', 'nb iii'], 'ireland': ['fai cup', 'fai national league', 'super cup'], 'israel': ['liga alef', 'liga leumit', 'state cup', 'super cup', 'toto cup'], 'italy': ['super cup', 'supercoppa italiana'], 'japan': ['super cup'], 'kazakhstan': ['2 division', 'second league', 'super cup'], 'mexico': ['liga de expansion mx', 'liga premier serie a', 'liga premier serie b', 'primera premier'], 'netherlands': ['super cup', 'tweede divisie'], 'northern ireland': ['charity shield', 'irish cup', 'premier intermediate league'], 'norway': ['2 division', '2 division group 1', '2 division group 2', '2 division play offs', '2 divisjon', '3 division', '3 divisjon', 'nm cupen', 'postnord ligaen', 'super cup'], 'paraguay': ['division intermedia', 'primera b', 'primera b nacional'], 'peru': ['liga 3'], 'poland': ['2 liga', 'ii liga', 'ii liga east', 'ii liga west', 'iii liga', 'iv liga', 'super cup'], 'portugal': ['liga 3', 'super cup', 'taca da liga'], 'qatar': ['emir cup', 'qatar cup', 'qsl cup', 'third division'], 'romania': ['liga 3', 'liga iii', 'liga iii play offs', 'liga iii serie 1', 'liga iii serie 10', 'liga iii serie 2', 'liga iii serie 3', 'liga iii serie 4', 'liga iii serie 5', 'liga iii serie 6', 'liga iii serie 7', 'liga iii serie 8', 'liga iii serie 9', 'supercupa'], 'scotland': ['league one'], 'serbia': ['prva liga', 'srpska liga', 'srpska liga belgrade', 'srpska liga east', 'srpska liga vojvodina', 'srpska liga west'], 'slovakia': ['2 liga', '3 liga', '3 liga bratislava', '3 liga center', '3 liga east', '3 liga play offs', '3 liga west', 'ii liga', 'iii liga'], 'slovenia': ['2 snl', '3 snl', 'slovenian cup'], 'south korea': ['k3 league'], 'spain': ['primera division rfef', 'primera division rfef group 1', 'primera division rfef group 2', 'primera division rfef group 3', 'primera division rfef group 4', 'primera division rfef group 5', 'primera division rfef play offs', 'primera federacion', 'super cup'], 'sweden': ['ettan', 'ettan norra', 'ettan relegation round', 'ettan sodra', 'svenska cupen'], 'switzerland': ['1 liga promotion', 'promotion league', 'schweizer cup'], 'turkey': ['2 lig', '2 lig red', '2 lig white', 'super cup'], 'ukraine': ['druha liga', 'druha liga group a', 'druha liga group b', 'druha liha', 'persha liga', 'persha liha', 'super cup'], 'uruguay': ['primera division amateur', 'primera divisional c'], 'usa': ['mls next pro', 'nisa', 'usl league one'], 'venezuela': ['tercera division'], 'wales': ['ardal leagues', 'cymru north', 'cymru south', 'welsh cup']}
INTERNATIONAL = {'UEFA Champions League', 'UEFA Europa League', 'UEFA Conference League',
    'UEFA Europa Conference League', 'AFC Champions League', 'AFC Champions League Elite',
    'CONMEBOL Libertadores', 'Copa Libertadores', 'CONMEBOL Sudamericana', 'Copa Sudamericana',
    'CONCACAF Champions League', 'CONCACAF Champions Cup'}
COUNTRY_ALIASES = {'united states': 'usa', 'united states of america': 'usa',
    'the netherlands': 'netherlands', 'czechia': 'czech republic', 'korea republic': 'south korea',
    'republic of ireland': 'ireland', 'turkiye': 'turkey'}
FORBIDDEN = re.compile(r'\b(?:u\s*\d{1,2}|under\s*\d*|youth|junior|juniors|reserve|reserves|academy|women|womens|femenina|feminino|femminile|frauen)\b')
TEAM_FORBIDDEN = re.compile(r'\b(?:u\s*\d{1,2}|under\s*\d+|youth|reserve|reserves|academy|jong)\b|\b(?:ii|iii|b)\s*$')
# Exact senior identities only. A whitelisted league can also contain genuine
# reserve teams (e.g. Dortmund II), so league membership cannot waive all suffixes.
SENIOR_ROMAN_NAMES = frozenset(('willem ii',))
TOP_NAMES = {k: {norm(n) for n in names} for k, names in TOP.items()}
LOWER_NAMES = {level: {k: {norm(n) for n in names} for k, names in mapping.items()}
               for level, mapping in ((2, SECOND), (3, THIRD), (4, FOURTH), (5, FIFTH))}
CUP_NAMES = {k: {norm(n) for n in names} for k, names in ALLOWED_CUPS.items()}
INTERNATIONAL_NAMES = {norm(n) for n in INTERNATIONAL}
NATIONAL_NAMES = {
    'uefa nations league': 'uefa', 'euro championship': 'uefa',
    'euro championship qualification': 'uefa', 'european championship qualification': 'uefa',
    'uefa euro qualification': 'uefa', 'euro qualification': 'uefa', 'euro qualifiers': 'uefa',
    'africa cup of nations': 'caf', 'africa cup of nations qualification': 'caf',
    'african cup of nations qualification': 'caf', 'afcon qualification': 'caf',
    'asian cup': 'afc', 'asian cup qualification': 'afc', 'afc asian cup qualification': 'afc',
    'afc asian cup': 'afc', 'copa america': 'conmebol', 'concacaf gold cup': 'concacaf',
    'concacaf nations league': 'concacaf', 'ofc nations cup': 'ofc',
    'world cup': 'fifa', 'fifa world cup': 'fifa',
}
for region, confederation in {
    'europe': 'uefa', 'uefa': 'uefa', 'south america': 'conmebol', 'conmebol': 'conmebol',
    'africa': 'caf', 'caf': 'caf', 'asia': 'afc', 'afc': 'afc',
    'north america': 'concacaf', 'concacaf': 'concacaf', 'oceania': 'ofc', 'ofc': 'ofc',
    'play offs': 'fifa', 'playoffs': 'fifa', 'intercontinental': 'fifa',
}.items():
    for prefix in ('world cup qualification', 'wc qualification', 'fifa world cup qualification'):
        NATIONAL_NAMES[f'{prefix} {region}'] = confederation


def national_competition(value):
    name = norm(value)
    if FORBIDDEN.search(name) or 'friendl' in name:
        return None
    if name in NATIONAL_NAMES:
        return NATIONAL_NAMES[name]
    # Prefer regional qualifiers over the generic World Cup name.
    prefix = max((key for key in NATIONAL_NAMES if name.startswith(key+' ')), key=len, default=None)
    return NATIONAL_NAMES.get(prefix)


BLOCKED_NAMES = {country: tuple(norm(name) for name in families)
                 for country, families in BLOCKED_FAMILIES.items()}


def excluded_family(country, name):
    return any(name == family or name.startswith(family+' ') for family in BLOCKED_NAMES.get(country, ()))


def browser_exclusions():
    """Country-scoped names v2.4 retired, so stored boards cannot reshow them."""
    result = {country: set(names) for country, names in BLOCKED_NAMES.items()}
    for country, names in RETIRED_BROWSER.items():
        result.setdefault(country, set()).update(norm(name) for name in names)
    return {country: sorted(names) for country, names in sorted(result.items())}


def profile(league):
    country, name = norm(league.get('country')), norm(league.get('name'))
    country = COUNTRY_ALIASES.get(country, country)
    allowed, tier, reason = False, 'blocked', 'competition_not_whitelisted'
    if 'friendl' in name: reason = 'friendly'
    elif FORBIDDEN.search(name): reason = 'youth_reserve_or_nonlisted_senior_category'
    elif excluded_family(country, name): reason = 'excluded_lower_division'
    elif national_competition(name):
        allowed, tier, reason = True, 'national_team', 'whitelisted_official_national_team'
    elif name in INTERNATIONAL_NAMES and country in ('world', 'europe', 'asia', 'international', 'north america', 'south america'):
        allowed, tier, reason = True, 'international_cup', 'whitelisted_international_cup'
    elif name in TOP_NAMES.get(country, set()):
        allowed, tier, reason = True, 'senior_top_division', 'whitelisted_top_division'
    elif country in TOP_NAMES and name in LOWER_NAMES[2].get(country, set()):
        if country in BLOCKED_SECOND:
            reason = 'excluded_lower_division'
        else:
            allowed, tier, reason = True, 'senior_division_2', 'whitelisted_second_division'
    elif country in TOP_NAMES and name in LOWER_NAMES[3].get(country, set()):
        quality = QUALITY_THIRD_NAMES.get(country, ())
        if quality is None or name in {norm(n) for n in quality}:
            allowed, tier, reason = True, 'senior_division_3', 'whitelisted_third_division'
        else:
            reason = 'excluded_lower_division'
    elif name in LOWER_NAMES[4].get(country, ()):
        allowed, tier, reason = True, 'senior_division_4', 'whitelisted_quality_exception'
    elif name in LOWER_NAMES[5].get(country, ()):
        allowed, tier, reason = True, 'senior_division_5', 'whitelisted_quality_exception'
    elif name in CUP_NAMES.get(country, set()):
        allowed, tier, reason = True, 'national_cup', 'whitelisted_national_cup'
    return {'allowed': allowed, 'score': 84 if allowed else 0, 'tier': tier, 'reason': reason,
            'policy_id': SCOPE_ID}


def fixture_profile(raw):
    result = profile(raw.get('league') or {})
    teams = raw.get('teams') or {}
    def reserve(side):
        name = norm((teams.get(side) or {}).get('name'))
        return bool(TEAM_FORBIDDEN.search(name)) and not (result['allowed'] and name in SENIOR_ROMAN_NAMES)
    if any(reserve(side) for side in ('home', 'away')):
        result.update(allowed=False, score=0, tier='blocked', reason='youth_or_reserve_fixture')
    return result


def fixture_allowed(raw, excluded=()):
    return (raw.get('fixture') or {}).get('id') is not None and fixture_profile(raw)['allowed']


def output_profile(item):
    meta = item.get('fixture') or {}
    return fixture_profile({'league': {'name': meta.get('league'), 'country': meta.get('country')},
        'teams': {s: {'name': meta.get(s)} for s in ('home', 'away')}})


def output_allowed(item, excluded=()):
    return (item.get('fixture') or {}).get('fixture_id') is not None and output_profile(item)['allowed']


def excluded_known_meta(meta):
    """Older callers sometimes know only fixture ID and kickoff."""
    return bool(meta.get('country') and meta.get('league') and not output_allowed({'fixture': meta}))


# Clear per-fixture exclusion reasons (22/12/2026 coverage fix A): the board
# only kept aggregate counts, so a real match outside Gold had no readable
# explanation. Greece and Super Cups stay closed; they are only labelled.
EXCLUDED_SAMPLE_LIMIT = 60
REASON_LABELS = {
    'competition_not_whitelisted': 'Competizione non nella lista Gold (non aperta)',
    'excluded_lower_division': 'Divisione inferiore chiusa per scelta di copertura',
    'friendly': 'Amichevole esclusa',
    'youth_reserve_or_nonlisted_senior_category': 'Giovanili, riserve o categoria non senior esclusa',
    'youth_or_reserve_fixture': 'Squadra giovanile o riserva esclusa',
}


def reason_label(country, league, reason):
    name, place = norm(league), norm(country)
    if 'super cup' in name or 'supercoppa' in name or 'supercupa' in name:
        return 'Supercoppa chiusa per scelta di copertura (non aperta)'
    if place == 'greece':
        return 'Grecia non nella lista competizioni Gold (non aperta)'
    return REASON_LABELS.get(reason, 'Esclusa dalla lista competizioni Gold')


def excluded_entry(fixture_id, kickoff, home, away, country, league, reason):
    return {'fixture_id': str(fixture_id) if fixture_id is not None else None,
            'kickoff': kickoff, 'home': home, 'away': away,
            'country': country, 'league': league, 'reason': reason,
            'reason_label': reason_label(country, league, reason)}


def provider_excluded_entry(raw, decision):
    fixture, league, teams = raw.get('fixture') or {}, raw.get('league') or {}, raw.get('teams') or {}
    return excluded_entry(fixture.get('id'), fixture.get('date'),
                          (teams.get('home') or {}).get('name'),
                          (teams.get('away') or {}).get('name'),
                          league.get('country'), league.get('name'),
                          decision['reason'])


def merge_excluded_sample(previous, entries):
    """Bounded, deduplicated sample; senior exclusions first, then kickoff."""
    seen, merged = set(), []
    for entry in list(previous or []) + list(entries or []):
        if not isinstance(entry, dict):
            continue
        key = (entry.get('fixture_id'), entry.get('reason'))
        if key in seen:
            continue
        seen.add(key)
        merged.append(entry)
    weak = ('friendly', 'youth_reserve_or_nonlisted_senior_category',
            'youth_or_reserve_fixture')
    merged.sort(key=lambda e: (e.get('reason') in weak, e.get('kickoff') or '',
                               str(e.get('fixture_id'))))
    return merged[:EXCLUDED_SAMPLE_LIMIT]



def enforce_day(day):
    kept, removed, sample = [], Counter(), []
    previous = day.get('gold_scope') or {}
    for item in day.get('matches', []):
        decision = output_profile(item)
        if output_allowed(item):
            item['gold_scope'] = decision
            kept.append(item)
        else:
            removed[decision['reason']] += 1
            meta = item.get('fixture') or {}
            sample.append(excluded_entry(meta.get('fixture_id'), meta.get('kickoff'),
                meta.get('home'), meta.get('away'), meta.get('country'),
                meta.get('league'), decision['reason']))
    day['matches'] = kept
    if previous.get('policy_id') == SCOPE_ID:
        removed.update(previous.get('exclusion_reasons') or {})
        sample = merge_excluded_sample(previous.get('excluded_sample'), sample)
    else:
        sample = merge_excluded_sample([], sample)
    # Totals per reason (27/12/2026): the provider schedule, when a
    # scan read it, counts every excluded fixture once per reason;
    # otherwise the saved-schedule removals are the only honest total.
    # The bounded sample must say when it was cut at the limit, so a
    # 60-row sample is never read as the whole excluded list.
    provider_reasons = previous.get('exclusion_provider_reasons')
    if not (previous.get('policy_id') == SCOPE_ID
            and isinstance(provider_reasons, dict) and provider_reasons
            and all(isinstance(v, int) for v in provider_reasons.values())):
        provider_reasons = None
    reason_totals = dict(provider_reasons) if provider_reasons else dict(removed)
    excluded_total = sum(reason_totals.values())
    sample_truncated = excluded_total > len(sample)
    day['gold_scope'] = {'policy_id': SCOPE_ID, 'allowed_fixtures': len(kept),
        'excluded_fixtures': sum(removed.values()), 'exclusion_reasons': dict(removed),
        'exclusion_reason_totals': reason_totals,
        'exclusion_totals_basis': ('provider_schedule' if provider_reasons
                                   else 'saved_schedule'),
        'excluded_fixtures_total': excluded_total,
        'excluded_sample': sample,
        'excluded_sample_size': len(sample),
        'excluded_sample_limit': EXCLUDED_SAMPLE_LIMIT,
        'excluded_sample_truncated': sample_truncated,
        **({'excluded_provider_fixtures': previous['excluded_provider_fixtures'],
            'exclusion_provider_reasons': dict(provider_reasons)}
           if provider_reasons
           and isinstance(previous.get('excluded_provider_fixtures'), int) else {}),
        'romania_allowed': True, 'scope': 'selected_senior_divisions_cups_and_official_national_teams'}
    coverage = day.setdefault('universal_coverage', {})
    if coverage.get('competition_policy') != SCOPE_ID:
        # A saved schedule cannot establish the size of a fresh provider list.
        coverage.update(previous_available_fixture_ids=coverage.get('available_fixture_ids'),
                        available_fixture_ids=None, coverage_basis='saved_schedule')
    coverage.update(displayed_fixtures=len(kept), competition_policy=SCOPE_ID,
                    excluded_from_saved_schedule=sum(removed.values()),
                    exclusion_reason_totals=reason_totals,
                    excluded_fixtures_total=excluded_total,
                    excluded_sample_size=len(sample),
                    excluded_sample_truncated=sample_truncated)
    return sum(removed.values())



def browser_data():
    return {'id': SCOPE_ID, 'aliases': COUNTRY_ALIASES, 'retired': browser_exclusions(),
            'national': sorted(NATIONAL_NAMES)}


if __name__ == '__main__':
    import hashlib
    from pathlib import Path
    import sys
    if sys.argv[1:] != ['--sync-browser']:
        raise SystemExit('Usage: python src/gold_competitions.py --sync-browser')
    web = Path(__file__).resolve().parents[1] / 'web'
    asset = web / 'competition-scope.js'
    data = json.dumps(browser_data(), sort_keys=True, separators=(',', ':'))
    script, changed = re.subn(r'^  const rules = .*?;$', lambda _: '  const rules = '+data+';',
                              asset.read_text(), flags=re.M)
    if changed != 1:
        raise ValueError('Missing competition manifest in browser asset')
    asset.write_text(script)
    digest = hashlib.sha256(asset.read_bytes()).hexdigest()[:12]
    for page in ('index.html', 'gold-dashboard-live.html'):
        path = web / page
        path.write_text(re.sub(r'competition-scope\.js\?v=[a-f0-9]+', 'competition-scope.js?v='+digest, path.read_text()))
