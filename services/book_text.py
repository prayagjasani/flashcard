"""Turn the text of a German book page into sentences and vocabulary."""
import re

STOP_WORDS = set("""
ab aber alle allem allen aller alles als also am an ander andere anderem anderen anderer anderes auch auf aus
außer bei beide beiden beim bin bis bist da dabei dadurch dafür dagegen daher dahin damit danach daneben dann daran
darauf daraus darin darüber darum darunter das dass davon davor dazu dein deine deinem deinen deiner deines dem den
denen denn dennoch deren der derer des deshalb dessen dich die dies diese dieselbe dieselben diesem diesen dieser
dieses dir doch dort du durch dürfen darf durfte ein eine einem einen einer eines einander er es etwas euch euer eure
eurem euren eurer für gegen gewesen gibt haben habe habt hat hatte hatten hättet hätte hätten hast hier hin hinter ich
ihm ihn ihnen ihr ihre ihrem ihren ihrer ihres im in indem ins ist ja je jede jedem jeden jeder jedes jedoch jene
jenem jenen jener jenes kann kannst kein keine keinem keinen keiner keines können könnt könnte könnten konnte konnten
man manche manchem manchen mancher manches mein meine meinem meinen meiner meines mich mir mit mögen mag möchte
möchten müssen muss musst müsst musste mussten nach nein neben nicht nichts noch nun nur ob obwohl oder ohne schon sehr
sein seine seinem seinen seiner seines seit seid selbst sich sie sind so sogar solche solchem solchen solcher solches
sollen soll sollte sollten sondern sonst über um und uns unser unsere unserem unseren unserer unter vom von vor war
waren warst wart wäre wären warum was weder weil welche welchem welchen welcher welches wem wen wenn wer werden werde
wird wirst wurde wurden worden würde würden wessen wie wieder wir wo wobei wodurch woher wohin wollen will wollte
wollten worauf woran womit zu zum zur zwar zwischen eins zwei drei vier fünf sechs sieben acht neun zehn elf zwölf
""".split())
ABBREVIATION = re.compile(
    r"(?:^|[\s(„»«\"])(?:[A-Za-zÄÖÜäöü]|\d{1,2}|Dr|Prof|Hr|Fr|Nr|St|Str|Bd|S|bzw|ca|usw|etc|vgl|Abb|Kap|Mio|Mrd|geb|evtl|ggf|inkl)\.$")
ARTICLE = re.compile(r"^(?:der|die|das|sich|\(sich\))\s+", re.IGNORECASE)


def letters(text):
    return sum(char.isalpha() for char in text)


def clean(raw):
    """Undo the line breaks and hyphenation of a printed page."""
    text = raw.replace("\r\n", "\n").replace("\r", "\n").replace("\u00ad", "")
    text = re.sub(r"[\ufffe\x02]\s*", "", text)
    text = re.sub(r"(?<=[a-zäöüß])[-‐¬]\n\s*(?=[a-zäöüß])", "", text)
    lines = [re.sub(r"[ \t\u00a0]+", " ", line).strip() for line in text.split("\n")]
    # A bare number on the first or last line is the page number.
    filled = [i for i, line in enumerate(lines) if line]
    for i in {filled[0], filled[-1]} if len(filled) > 1 else ():
        if re.fullmatch(r"[-–\s]*\d{1,4}[-–\s]*", lines[i]):
            lines[i] = ""
    longest = max((len(line) for line in lines), default=0)
    paragraphs, current = [], []
    for line in lines:
        if line:
            current.append(line)
        # A blank line, or a short line that ends a sentence, closes a paragraph.
        if current and (not line or (len(line) < longest * .75 and re.search(r"[.!?…][\"“«»‘’)]*$", line))):
            paragraphs.append(" ".join(current))
            current = []
    if current:
        paragraphs.append(" ".join(current))
    return paragraphs


def split_sentences(paragraph):
    result, start = [], 0
    for match in re.finditer(r"[.!?…]+[\"“”«»‘’)]*\s+(?=[\"„“»«‚(–-]*\s?[A-ZÄÖÜ0-9])", paragraph):
        piece = paragraph[start:match.end()].strip()
        if ABBREVIATION.search(piece):
            continue
        result.append(piece)
        start = match.end()
    if paragraph[start:].strip():
        result.append(paragraph[start:].strip())
    return result


def page_sentences(raw):
    return [dict(de=sentence, paragraph=i) for i, paragraph in enumerate(clean(raw))
            for sentence in split_sentences(paragraph)]


def headword(text):
    """The word without its article, used to recognize words already studied."""
    return ARTICLE.sub("", " ".join(text.split()))


def vocabulary(found, sentences):
    """Validate the words suggested for a page and give each its real sentence."""
    result, seen = [], set()
    for item in found:
        if not isinstance(item, dict) or not all(
                isinstance(item.get(key), str) and item[key].strip() for key in ("de", "en")):
            continue
        de, en = " ".join(item["de"].split()), " ".join(item["en"].split())
        core = headword(de)
        if core in seen or letters(core) < 2 or len(de.split()) > 5:
            continue
        if all(part.lower() in STOP_WORDS for part in re.findall(r"[^\W\d_]+", core)):
            continue
        form = item["form"].strip() if isinstance(item.get("form"), str) and item["form"].strip() else core
        index = item.get("sentence")
        index = int(index) if str(index).isdigit() else -1
        pattern = re.compile(r"(?<!\w)" + re.escape(form.split()[0]) + r"(?!\w)", re.IGNORECASE)
        # Trust the number only if the word is really in that sentence.
        if not (0 <= index < len(sentences) and pattern.search(sentences[index]["de"])):
            index = next((i for i, sentence in enumerate(sentences) if pattern.search(sentence["de"])), None)
        if index is None:
            continue
        seen.add(core)
        result.append(dict(de=de, en=en, form=form, sentence=index))
    return result
