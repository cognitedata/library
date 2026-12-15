import re
import string

# Abbreviations and product names written with fixed capitals, keyed by their lowercase form. "at11" is the
# CFIHOS "at 1/1 load" (full load). "ex" is left out: in piExDesc it means exception, not the Ex marking.
FIXED_CASE = {
    "abc": "ABC",
    "atex": "ATEX",
    "aveva": "AVEVA",
    "cfihos": "CFIHOS",
    "dt": "DT",
    "at11": "at 1/1",
    "eu": "EU",
    "id": "ID",
    "io": "IO",
    "ip": "IP",
    "lci": "LCI",
    "ndt": "NDT",
    "opc": "OPC",
    "opcua": "OPC UA",
    "ped": "PED",
    "pi": "PI",
    "rcm": "RCM",
    "spn": "SPN",
    "ssd": "SSD",
    "svg": "SVG",
    "ua": "UA",
    "uom": "UOM",
    "utc": "UTC",
    "wbs": "WBS",
}
# Names the word rules cannot split correctly.
WHOLE_NAME_OVERRIDES = {
    "I OType": "IO type",
    "iOType": "IO type",
    "Object3 D": "Object 3D",
    "Object3D": "Object 3D",
    "object3D": "Object 3D",
}
CAMEL_CASE_PART = re.compile(r"[A-Z]+(?=[A-Z][a-z])|[A-Z]?[a-z]+\d*|[A-Z]+\d*|\d+")


def _words(name: str) -> list[str]:
    words: list[str] = []
    for word in name.split():
        if word.isalnum() and re.search(r"[a-z][A-Z]|[A-Z][A-Z][a-z]", word):
            words.extend(CAMEL_CASE_PART.findall(word))
        else:
            words.append(word)
    return words


def _case_word(word: str) -> str:
    core = word.strip(string.punctuation)
    if core.lower() in FIXED_CASE:
        return word.replace(core, FIXED_CASE[core.lower()])
    if len(core) == 1 or re.fullmatch(r"[A-Z0-9]{2,}", core):
        return word
    return word.lower()


def display_name(name: str) -> str:
    """Turn a property identifier or Title Case label into a sentence-case display name.

    Args:
        name: camelCase identifier (``lowerLimitDesignTemperature``) or label (``Design Pressure Max UOM``).

    Returns:
        The sentence-case name, e.g. ``Lower limit design temperature`` or ``Design pressure max UOM``.
    """
    if name in WHOLE_NAME_OVERRIDES:
        return WHOLE_NAME_OVERRIDES[name]
    words = [_case_word(word) for word in _words(name)]
    if not words:
        return name
    sentence = " ".join(words)
    return sentence[0].upper() + sentence[1:]
