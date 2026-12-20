"""Ajoute à chaque diapositive une transition « fondu » et des apparitions en fondu, en cascade, au début de la diapositive.

Les formes à animer portent un nom « a<étape>_... » (objectName pptxgenjs) : même étape = même instant,
étapes espacées de STEP ms, sans clic. Usage : python animate.py entree.pptx sortie.pptx
"""
import re
import sys
import zipfile

from lxml import etree

NS = {
    "p": "http://schemas.openxmlformats.org/presentationml/2006/main",
    "a": "http://schemas.openxmlformats.org/drawingml/2006/main",
}
P = "{%s}" % NS["p"]
STEP, DUR = 260, 480


def timing_xml(groups):
    """groups : liste ordonnée de listes (spid, kind) ; kind = sp | pic | graphicFrame."""
    ids = iter(range(5, 100000))
    effects = []
    for step, shapes in enumerate(groups):
        for spid, _kind in shapes:
            a, b, c = next(ids), next(ids), next(ids)
            effects.append(
                f'<p:par><p:cTn id="{a}" presetID="10" presetClass="entr" presetSubtype="0" fill="hold" grpId="0" nodeType="withEffect">'
                f'<p:stCondLst><p:cond delay="{step * STEP}"/></p:stCondLst><p:childTnLst>'
                f'<p:set><p:cBhvr><p:cTn id="{b}" dur="1" fill="hold"><p:stCondLst><p:cond delay="0"/></p:stCondLst></p:cTn>'
                f'<p:tgtEl><p:spTgt spid="{spid}"/></p:tgtEl><p:attrNameLst><p:attrName>style.visibility</p:attrName></p:attrNameLst>'
                f'</p:cBhvr><p:to><p:strVal val="visible"/></p:to></p:set>'
                f'<p:animEffect transition="in" filter="fade"><p:cBhvr><p:cTn id="{c}" dur="{DUR}"/>'
                f'<p:tgtEl><p:spTgt spid="{spid}"/></p:tgtEl></p:cBhvr></p:animEffect>'
                f'</p:childTnLst></p:cTn></p:par>'
            )
    bld = []
    for shapes in groups:
        for spid, kind in shapes:
            if kind == "sp":
                bld.append(f'<p:bldP spid="{spid}" grpId="0" animBg="1"/>')
            elif kind == "graphicFrame":
                bld.append(f'<p:bldGraphic spid="{spid}" grpId="0"><p:bldAsOne/></p:bldGraphic>')
    return (
        f'<p:timing xmlns:p="{NS["p"]}"><p:tnLst><p:par><p:cTn id="1" dur="indefinite" restart="never" nodeType="tmRoot"><p:childTnLst>'
        '<p:seq concurrent="1" nextAc="seek"><p:cTn id="2" dur="indefinite" nodeType="mainSeq"><p:childTnLst>'
        '<p:par><p:cTn id="3" fill="hold"><p:stCondLst><p:cond delay="indefinite"/><p:cond evt="onBegin" delay="0"><p:tn val="2"/></p:cond>'
        '</p:stCondLst><p:childTnLst><p:par><p:cTn id="4" fill="hold"><p:stCondLst><p:cond delay="0"/></p:stCondLst><p:childTnLst>'
        + "".join(effects)
        + '</p:childTnLst></p:cTn></p:par></p:childTnLst></p:cTn></p:par>'
        '</p:childTnLst></p:cTn><p:prevCondLst><p:cond evt="onPrev" delay="0"><p:tgtEl><p:sldTgt/></p:tgtEl></p:cond></p:prevCondLst>'
        '<p:nextCondLst><p:cond evt="onNext" delay="0"><p:tgtEl><p:sldTgt/></p:tgtEl></p:cond></p:nextCondLst></p:seq>'
        '</p:childTnLst></p:cTn></p:par></p:tnLst>'
        + (f'<p:bldLst>{"".join(bld)}</p:bldLst>' if bld else "")
        + "</p:timing>"
    )


def process(xml: bytes) -> tuple[bytes, int]:
    root = etree.fromstring(xml)
    steps = {}
    for nv in root.iter(P + "cNvPr"):
        m = re.match(r"a(\d+)_", nv.get("name", ""))
        if not m:
            continue
        shape = nv.getparent().getparent()          # p:nvSpPr -> p:sp / p:pic / p:graphicFrame
        kind = etree.QName(shape).localname
        if kind not in ("sp", "pic", "graphicFrame"):
            continue
        steps.setdefault(int(m.group(1)), []).append((nv.get("id"), kind))
    for old in root.findall(P + "transition") + root.findall(P + "timing"):
        root.remove(old)
    anchor = root.find(P + "clrMapOvr")
    if anchor is None:
        anchor = root.find(P + "cSld")
    pos = list(root).index(anchor) + 1
    trans = etree.fromstring(f'<p:transition xmlns:p="{NS["p"]}" spd="med"><p:fade/></p:transition>')
    root.insert(pos, trans)
    n = 0
    if steps:
        groups = [steps[k] for k in sorted(steps)]
        n = sum(len(g) for g in groups)
        root.insert(pos + 1, etree.fromstring(timing_xml(groups)))
    return etree.tostring(root, xml_declaration=True, encoding="UTF-8", standalone=True), n


def main(src, dst):
    with zipfile.ZipFile(src) as zin, zipfile.ZipFile(dst, "w", zipfile.ZIP_DEFLATED) as zout:
        for item in zin.infolist():
            data = zin.read(item.filename)
            if re.fullmatch(r"ppt/slides/slide\d+\.xml", item.filename):
                data, n = process(data)
                print(f"{item.filename}: transition fondu, {n} formes animées")
            zout.writestr(item, data)


if __name__ == "__main__":
    main(sys.argv[1], sys.argv[2])
