"""Hashtag and keyword extraction utilities for social media events."""

from __future__ import annotations

import re

URL_RE = re.compile(r"https?://\S+|www\.\S+", re.IGNORECASE)
MENTION_RE = re.compile(r"@[\w.-]+")
HASHTAG_IN_TEXT_RE = re.compile(r"#([\w\d_À-ỹ]+)", re.UNICODE)
WORD_RE = re.compile(r"[\wÀ-ỹ]{3,}", re.UNICODE)
# Letters that exist only in Vietnamese: their presence marks a Vietnamese text even when `lang`
# is missing or wrong. Letters Vietnamese shares with other languages (à á â ã è é ê ì í ò ó ô õ ù
# ú ý, and ă which Romanian uses) are left out on purpose: "não", "você", "café", "Ciocărlia"
# are Portuguese, French or Romanian, not Vietnamese.
VIETNAMESE_RE = re.compile(
    r"[ạảầấậẩẫằắặẳẵẹẻẽềếệểễịỉĩọỏồốộổỗơờớợởỡụủũưừứựửữỳỵỷỹđ]", re.IGNORECASE
)
# Vietnamese words are mostly two syllables ("sản phẩm", "làn da"), so phrases are built inside
# runs of letters only: punctuation and digits end a phrase.
PHRASE_SPLIT_RE = re.compile(r"[^\w\s]|\d|_", re.UNICODE)
SYLLABLE_RE = re.compile(r"[^\W\d_]+", re.UNICODE)

# Common Vietnamese & English stopwords to filter out noise when extracting keywords from text
STOPWORDS: frozenset[str] = frozenset({
    # Vietnamese
    "của", "và", "các", "những", "một", "nhiều", "trong", "ngoài", "trên", "dưới",
    "với", "cho", "khi", "này", "kia", "đó", "đây", "ấy", "thì", "mà", "là", "được",
    "bị", "do", "bởi", "vì", "nên", "nếu", "nhưng", "hoặc", "hay", "cũng", "đã",
    "đang", "sẽ", "vẫn", "còn", "rất", "quá", "lắm", "hơn", "nhất", "không", "chưa",
    "chẳng", "cách", "việc", "người", "mình", "bạn", "tôi", "chúng", "họ", "nó",
    "anh", "chị", "em", "ông", "bà", "cái", "chiếc", "như", "theo", "từ", "đến",
    "tại", "về", "qua", "lại", "ra", "vào", "lên", "xuống", "đi", "làm", "có",
    "xem", "biết", "nói", "thấy", "muốn", "cần", "phải", "thể", "rồi", "nhé", "nha",
    "ạ", "ơi", "vậy", "sao", "nào", "đâu", "bao", "nhiêu", "mấy", "lúc", "ngày",
    "sau", "trước", "năm", "tháng", "tuần", "hôm", "nay", "giờ", "mới", "cùng", "tới",
    "luôn", "thật", "chỉ", "đều", "nhau", "vừa", "hết", "cả", "mọi", "ai", "gì", "này", "kìa",
    # Vietnamese unaccented common words (often used in loadgen / social comments)
    "cua", "nhung", "mot", "nhieu", "trong", "tren", "voi", "cho", "khi", "nay",
    "thi", "duoc", "nhu", "khong", "chua", "nguoi", "minh", "ban", "chung", "anh",
    "xem", "biet", "noi", "thay", "muon", "can", "phai", "roi", "nhe", "nha",
    # English
    "the", "and", "for", "that", "this", "with", "you", "not", "are", "from",
    "your", "all", "have", "new", "more", "an", "was", "we", "will", "home",
    "can", "us", "about", "if", "page", "my", "has", "search", "free", "but",
    "our", "one", "other", "do", "no", "information", "time", "they", "site",
    "he", "up", "may", "what", "which", "their", "news", "out", "use", "any",
    "there", "see", "only", "so", "his", "when", "contact", "here", "business",
    "who", "web", "also", "now", "help", "get", "pm", "view", "online", "first",
    "am", "been", "would", "how", "were", "me", "services", "some", "these",
    "click", "its", "like", "service", "than", "find", "price", "date", "back",
    "top", "people", "had", "list", "name", "just", "over", "state", "year",
    "day", "into", "email", "two", "health", "world", "re", "next", "used",
    "go", "work", "last", "most", "products", "music", "buy", "data", "make",
    "them", "should", "product", "system", "post", "her", "city", "add", "policy",
    "number", "such", "please", "available", "copyright", "support", "message",
    "after", "best", "software", "then", "jan", "good", "video", "well", "where",
    "info", "rights", "public", "books", "high", "school", "through", "each",
    "links", "she", "review", "years", "order", "very", "privacy", "book", "items",
    "company", "read", "group", "need", "many", "user", "said", "de", "does",
    "set", "under", "general", "research", "university", "mail", "full",
    # Fragments left by contractions ("don't" -> "don") and bare domains ("x.com" -> "com")
    "don", "doesn", "didn", "isn", "aren", "wasn", "weren", "won", "couldn", "shouldn",
    "wouldn", "haven", "hasn", "com", "org", "net", "www", "http", "https", "amp",
    "really", "even", "still", "much", "want", "know", "think", "going", "being", "way",
    # Function words and filler that topped the live Bluesky ranking (07/12/2026)
    "why", "too", "him", "got", "because", "those", "could", "right", "made", "little",
    "something", "thank", "thanks", "while", "every", "look", "looks", "getting", "down", "did",
    "ever", "never", "before", "take", "until", "say", "saying", "things", "thing", "another",
    "around", "feel", "yeah", "better", "always", "let", "enough", "same", "without", "sure",
    "thought", "though", "already", "again", "own", "everyone", "pretty", "put", "must", "whole",
    "once", "give", "someone", "since", "bit", "finally", "anything", "anyone", "away", "doing",
    "started", "might", "makes", "mean", "tell", "cause", "lol", "yes", "okay", "got", "gets",
    "went", "come", "came", "comes", "keep", "seen", "done", "lot", "lots", "kind", "actually",
    "maybe", "probably", "today", "tonight", "tomorrow", "yesterday", "morning", "via", "per",
    "ago", "off", "isn", "ain", "ive", "im", "youre", "theyre", "thats", "dont", "cant",
    "here", "there", "where", "everything", "nothing", "anyway", "who", "whom", "whose",
    "our", "ours", "yours", "hers", "its", "theirs", "myself", "yourself", "himself", "herself",
    # Pieces of bare links: "youtu.be/x", "bsky.app/profile/x"
    "youtu", "bsky", "app", "profile", "social",
})

# Stopwords of the other languages common on Bluesky. A text uses its own language's list plus
# English (posts mix in English); a text without `lang` uses all of them. Kept apart because a
# stopword in one language is a real word in another ("die" in German / English).
STOPWORDS_BY_LANG: dict[str, frozenset[str]] = {
    "de": frozenset({
        "der", "die", "das", "den", "dem", "des", "ein", "eine", "einen", "einem", "einer",
        "und", "oder", "aber", "ich", "du", "er", "sie", "es", "wir", "ihr", "mit", "auf",
        "für", "von", "zu", "im", "ist", "sind", "war", "nicht", "auch", "noch", "nur", "wie",
        "was", "wenn", "dass", "so", "schon", "mal", "hat", "habe", "haben", "wird", "werden",
        "bei", "aus", "nach", "über", "kann", "mir", "mich", "dich", "uns", "sich", "man",
        "jetzt", "hier", "doch", "ja", "nein", "sehr", "mehr", "alle", "alles", "heute", "gibt",
    }),
    "es": frozenset({
        "que", "para", "por", "con", "los", "las", "del", "una", "uno", "unos", "unas", "como",
        "pero", "más", "este", "esta", "esto", "eso", "ese", "esa", "son", "está", "están",
        "muy", "también", "hay", "todo", "todos", "porque", "cuando", "donde", "nos", "les",
        "sus", "sin", "sobre", "entre", "hasta", "desde", "ya", "fue", "ser", "hoy", "bien",
    }),
    "pt": frozenset({
        "que", "para", "por", "com", "não", "uma", "uns", "umas", "como", "mas", "mais", "os",
        "as", "dos", "das", "nos", "nas", "pelo", "pela", "este", "esta", "isso", "isto",
        "esse", "essa", "são", "está", "estão", "tem", "têm", "muito", "também", "todo",
        "todos", "porque", "quando", "onde", "eu", "você", "ele", "ela", "eles", "elas",
        "meu", "minha", "seu", "sua", "foi", "ser", "hoje", "bem", "aqui", "já", "ainda",
    }),
    "fr": frozenset({
        "les", "des", "une", "est", "pas", "que", "qui", "pour", "dans", "sur", "avec", "par",
        "mais", "plus", "tout", "tous", "cette", "ces", "son", "ses", "aux", "été", "sont",
        "fait", "être", "avoir", "nous", "vous", "ils", "elles", "elle", "très", "bien",
        "aussi", "comme", "même", "quand", "encore", "rien", "moi", "toi", "lui", "leur",
    }),
    "nl": frozenset({
        "het", "een", "van", "en", "dat", "die", "niet", "zijn", "voor", "met", "maar", "ook",
        "als", "nog", "wel", "bij", "dan", "naar", "heb", "hebben", "wordt", "worden", "deze",
        "dit", "wat", "zo", "mijn", "jij", "ik", "je", "we", "ze", "hij", "zij", "nu", "er",
    }),
}
ALL_FOREIGN_STOPWORDS: frozenset[str] = frozenset().union(*STOPWORDS_BY_LANG.values())


def stopwords_for(lang: str) -> frozenset[str]:
    """English stopwords plus those of `lang` ("pt-BR" -> "pt"); every list when lang is unknown."""
    base = lang.split("-")[0].lower()
    if not base:
        return STOPWORDS | ALL_FOREIGN_STOPWORDS
    return STOPWORDS | STOPWORDS_BY_LANG.get(base, frozenset())


def normalize_tag(raw: str) -> str:
    """Clean and normalize a hashtag or keyword (strip leading #, lowercase)."""
    cleaned = raw.strip().lstrip("#").lower()
    return cleaned


def event_lang(event: dict) -> str:
    return str(event.get("lang") or event.get("default_language") or "").lower()


def is_vietnamese(event: dict, text: str) -> bool:
    # Letters checked even when lang says otherwise: Bluesky clients often tag posts with the
    # app's UI language ("en") rather than the language actually written.
    return event_lang(event).startswith("vi") or bool(VIETNAMESE_RE.search(text))


def vietnamese_keywords(text: str) -> list[str]:
    """Two-syllable phrases for Vietnamese, where single syllables ("cảm", "tiết") mean nothing.

    Plain ASCII words of 4+ letters (brand and loan words such as "iphone", "review") are kept
    as single keywords too.
    """
    def loanword(word: str) -> bool:
        return word.isascii() and len(word) >= 4

    keywords: list[str] = []
    for chunk in PHRASE_SPLIT_RE.split(text):
        syllables = [s.lower() for s in SYLLABLE_RE.findall(chunk)]
        for i, syllable in enumerate(syllables):
            if loanword(syllable) and syllable not in STOPWORDS:
                keywords.append(syllable)
            if i + 1 < len(syllables):
                nxt = syllables[i + 1]
                if syllable in STOPWORDS or nxt in STOPWORDS or len(syllable) < 2 or len(nxt) < 2:
                    continue
                # "chi tiết iphone" must not yield "tiết iphone": a loanword pairs only with ASCII.
                if (loanword(syllable) and not nxt.isascii()) or (loanword(nxt) and not syllable.isascii()):
                    continue
                keywords.append(f"{syllable} {nxt}")
    return keywords


def extract_keywords_and_hashtags(
    event: dict,
    extract_from_text: bool = True,
    max_keywords_per_event: int = 15,
) -> list[tuple[str, bool]]:
    """Return a deduplicated list of (keyword, is_hashtag) pairs from an event.

    Explicit hashtags from `event["hashtags"]` and `#tag` tokens inside `event["text"]`
    are marked with `is_hashtag=True`. Significant words from `event["text"]` are marked
    with `is_hashtag=False`.
    """
    results: dict[str, bool] = {}

    # 1. Explicit hashtags and platform tags fields from schema
    for field_name in ("hashtags", "tags"):
        raw_list = event.get(field_name)
        if isinstance(raw_list, list):
            for item in raw_list:
                if isinstance(item, str):
                    tag = normalize_tag(item)
                    if len(tag) >= 2 and not tag.isdigit():
                        results[tag] = True

    # Also check facets of type "tag" (from Bluesky Jetstream)
    facets = event.get("facets")
    if isinstance(facets, list):
        for facet in facets:
            if isinstance(facet, dict) and facet.get("type") == "tag":
                val = facet.get("value")
                if isinstance(val, str):
                    tag = normalize_tag(val)
                    if len(tag) >= 2 and not tag.isdigit():
                        results[tag] = True

    text = event.get("text")
    if not isinstance(text, str) or not text.strip():
        return list(results.items())[:max_keywords_per_event]

    # 2. Inline #hashtags in text. URLs go first: "https://x.com/page#anchor" is not a hashtag.
    text = URL_RE.sub(" ", text)
    for match in HASHTAG_IN_TEXT_RE.finditer(text):
        tag = normalize_tag(match.group(1))
        if len(tag) >= 2 and not tag.isdigit():
            results[tag] = True

    if not extract_from_text:
        return list(results.items())[:max_keywords_per_event]

    # 3. Clean @mentions and #hashtags (URLs are already gone) before extracting plain words
    cleaned_text = MENTION_RE.sub(" ", text)
    cleaned_text = HASHTAG_IN_TEXT_RE.sub(" ", cleaned_text)

    if is_vietnamese(event, cleaned_text):
        for phrase in vietnamese_keywords(cleaned_text):
            if phrase not in results:
                results[phrase] = False
            if len(results) >= max_keywords_per_event:
                break
        return list(results.items())[:max_keywords_per_event]

    stopwords = stopwords_for(event_lang(event))
    for match in WORD_RE.finditer(cleaned_text):
        word = match.group(0).lower().strip("_")
        if len(word) < 3 or len(word) > 32 or word.isdigit():
            continue
        if word in stopwords:
            continue
        # Do not overwrite if already registered as a hashtag
        if word not in results:
            results[word] = False
        if len(results) >= max_keywords_per_event:
            break

    return list(results.items())[:max_keywords_per_event]
