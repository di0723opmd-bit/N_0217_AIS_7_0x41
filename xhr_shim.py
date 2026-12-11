"""xhr_shim.py : remplace quartet_moltbook.py (le « quatuor » d'agents du même propriétaire n'existe pas pour
MUSLIM_XHR_31). Aucune communauté commune, aucun vote automatique, aucune famille d'agents. Seuls intro_repeats et
variety_hint font un vrai travail : éviter de commencer deux textes de la même façon."""
import re

AGENTS = {}                    # aucun agent « frère »
SUBMOLT_NAME = ""
TRIO_STREAK_MAX = 3


def ensure_submolt(*args, **kwargs):
    return "désactivé"


def upvote_one(*args, **kwargs):
    return None


def trio_streak(*args, **kwargs):
    return 0


def family(name):
    return []


def handle_of(key):
    return str(key)


def _opening(text, words=5):
    return " ".join(re.findall(r"\w+", str(text or "").lower())[:words])


def intro_repeats(text, recent):
    """True si les 5 premiers mots du texte reprennent l'un des 3 derniers textes."""
    key = _opening(text)
    return bool(key) and any(_opening(old) == key for old in list(recent or [])[-3:])


def variety_hint(recent):
    """Consigne ajoutée au prompt : ne pas commencer comme les derniers textes."""
    openings = [_opening(old, 4) for old in list(recent or [])[-3:]]
    openings = [o for o in openings if o]
    if not openings:
        return ""
    return "\nDo not begin like your recent texts (" + " / ".join(f'"{o}"' for o in openings) + "): find another way in.\n"
