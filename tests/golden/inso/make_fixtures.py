import html
import io
from email.message import EmailMessage
from email.utils import format_datetime
from datetime import UTC, datetime, time
from pathlib import Path

from openpyxl import Workbook

OUT = Path(__file__).parent
SENDER = "SECURITY_REPORTS <reports@security-reports.example>"
RECIPIENT = "ingest@clear-pipeline.example"
AUTH_PASS = (
    "mx.mailbox.example; dkim=pass header.d=security-reports.example header.s=s1; "
    "dmarc=pass (p=reject) header.from=security-reports.example; spf=pass"
)
BANNER = "SYNTHETIC TEST FIXTURE - not a real security report"
FOOTER = f"This service provides security information to the NGO community. [{BANNER}]"

MULTI = {
    "date": datetime(2026, 10, 20, 9, 30, tzinfo=UTC),
    "subject_place": "SUDAN –DARFUR",
    "severity": "ATTENTION RECOMMENDED",
    "location": "Republic of Sudan, Darfur",
    "incident_type": "Conflict Impact Civilians, Risking Humanitarian Operations",
    "report_datetime": "20/10/2026 09:30",
    "information": [
        "On 18 October, in North Darfur, the RSF conducted artillery shelling on a market in El Fasher city, El Fasher locality. This resulted in four fatalities and nine injuries among civilians.",
        "Similarly, on 19 October in Tawila, North Darfur, an unknown actor conducted a drone strike near an IDP gathering point, resulting in an unspecified number of civilian casualties.",
        "Meanwhile, in South Darfur, on 19 October, SAF's drone strike hit a fuel depot in Nyala town, Nyala locality, damaging two trucks. No casualties were reported.",
    ],
    "analysis": [
        "Mid-October confirmed the trend of strikes on civilian infrastructure. On 02 October, an RSF drone strike on Kutum hit a water point, killing three civilians.",
        "Movements along the El Fasher - Tawila corridor are likely to remain exposed to indirect fire.",
    ],
    "advice": [
        "NGOs should review shelter-in-place procedures for staff in El Fasher and Tawila.",
        "NGOs should avoid gatherings near markets and fuel depots until the situation stabilises.",
    ],
    "issued_by": "Sudan Security Team",
    "serial": "SDN/Darfur/IR/20262010/R1",
    "serial_label": "INSO SERIAL #",
}

SINGLE = {
    **MULTI,
    "date": datetime(2026, 10, 14, 16, 5, tzinfo=UTC),
    "subject_place": "SUDAN –KHARTOUM",
    "location": "Republic of Sudan, Khartoum",
    "incident_type": "Crime",
    "report_datetime": "14/10/2026 16:05",
    "information": [
        "On 14 October, in Omdurman, Khartoum State, armed men stopped an NGO vehicle at an informal checkpoint and stole two phones and cash. No injuries were reported.",
    ],
    "analysis": ["Informal checkpoints have increased on secondary roads in Omdurman."],
    "advice": ["NGOs should use primary roads and travel in convoys of at least two vehicles."],
    "serial": "SDN/Khartoum/IR/20261410/R1",
    "serial_label": "SERIAL #",
}

NEW_YEAR = {
    **SINGLE,
    "date": datetime(2027, 1, 2, 8, 0, tzinfo=UTC),
    "location": "Republic of Sudan, Kassala",
    "subject_place": "SUDAN –KASSALA",
    "incident_type": "Crime, Risking Humanitarian Operations",
    "report_datetime": "02/01/2027 08:00",
    "information": [
        "On 30 December, in Kassala town, Kassala State, unidentified gunmen robbed an NGO guesthouse and assaulted a guard, who was injured.",
        "On 1 January, near Wad Sharifey camp, Kassala locality, a local NGO staff member was briefly detained by armed men.",
    ],
    "analysis": ["Criminality around Kassala town typically rises over the holiday period."],
    "advice": ["NGOs should reinforce guard shifts at guesthouses."],
    "serial": "SDN/Kassala/IR/20270201/R1",
}

HTML_ONLY = {**SINGLE, "html_only": True, "serial": "SDN/Khartoum/IR/20261410/R2"}
MISSING_SERIAL = {**SINGLE, "serial": None}
UNKNOWN_COUNTRY = {
    **SINGLE, "location": "Republic of Chad, Ouaddai", "subject_place": "CHAD –OUADDAI",
    "serial": "TCD/Ouaddai/IR/20261410/R1",
}
FORGED_SENDER = {**SINGLE, "auth": None, "serial": "SDN/Khartoum/IR/20261410/R9"}

FIXTURES = {
    "01_multi_incident": MULTI,
    "02_single_incident": SINGLE,
    "03_new_year": NEW_YEAR,
    "04_html_only": HTML_ONLY,
    "05_missing_serial": MISSING_SERIAL,
    "06_unknown_country": UNKNOWN_COUNTRY,
    "07_forged_sender": FORGED_SENDER,
}

STYLE = "body { font-family: Arial; } .banner { color: #ffffff; }"
CORRECTION = {
    "date": datetime(2026, 10, 21, 10, 0, tzinfo=UTC),
    "subject": "SUDAN – DARFUR: Conflict Impact Civilians",
    "banner": "REPORT CORRECTION",
    "reference": "SDN/Darfur/IR/20262010/R1-C",
    "sections": [
        ("Location", ["Republic of Sudan, North Darfur, El Fasher", "View on", "map", "13.6000, 25.3000"]),
        ("Incident", ["Conflict Impact Civilians"]),
        ("Date & Time", ["20/10/2026 09:30"]),
        ("Information", ["On 18 October, the RSF shelled a market in El Fasher, North Darfur. Three civilians were killed and twenty-one were injured."]),
        ("Analysis", ["On 02 October, a drone strike on Kutum killed five civilians. Shelling of markets is likely to continue."]),
        ("Advice", ["NGOs should avoid markets in El Fasher."]),
        ("Issued by", ["Sudan Security Team"]),
    ],
}
ALERT = {
    "date": datetime(2026, 10, 22, 7, 15, tzinfo=UTC),
    "subject": "ALERT – SUDAN – KHARTOUM: Crime",
    "banner": "ALERT",
    "reference": "SDN/Khartoum/IR/20262210/A1",
    "sections": [
        ("Location", ["Republic of Sudan, Khartoum, Omdurman", "View on", "map", "15.6000, 32.4000"]),
        ("Incident", ["Crime"]),
        ("Date & Time", ["22/10/2026 07:00"]),
        ("Information", ["On 22 October, armed men robbed an NGO vehicle in Omdurman, Khartoum State. No casualties were reported."]),
        ("Advice", ["NGOs should suspend movements in Omdurman."]),
        ("Issued by", ["Sudan Security Team"]),
    ],
}
ALERT_UPDATE = {
    **ALERT,
    "date": datetime(2026, 10, 22, 15, 0, tzinfo=UTC),
    "subject": "ALERT UPDATE – SUDAN – KHARTOUM: Crime",
    "banner": "ALERT UPDATE",
    "reference": "SDN/Khartoum/IR/20262210/A1-U1",
    "sections": [
        *ALERT["sections"][:3],
        ("Updated information", ["On 22 October, police recovered the stolen NGO vehicle in Omdurman and arrested two men."]),
        ("Updated advice", ["NGOs can resume movements in Omdurman."]),
        ("Initial report", []),
        *ALERT["sections"][3:],
    ],
}
ALERT_UPDATE_FR = {
    "date": datetime(2026, 10, 23, 12, 0, tzinfo=UTC),
    "subject": "MISE À JOUR – SOUDAN – KASSALA : Conflit",
    "banner": "MISE À JOUR DE L'ALERTE",
    "reference": "SDN/Kassala/IR/20262310/A2-U1",
    "sections": [
        ("Localisation", ["Soudan, Kassala", "Voir", "sur la carte", "15.4500, 36.4000"]),
        ("Incident", ["Conflit"]),
        ("Date et heure", ["23/10/2026 11:00"]),
        ("Informations mises à jour", ["Le 23 octobre, une frappe de drone à Kassala a tué trois civils. Aucun blessé n'a été signalé."]),
        ("Conseils mis à jour", ["Les ONG doivent éviter le centre de Kassala."]),
        ("Rapport initial", ["Le 23 octobre, une explosion a été entendue à Kassala."]),
        ("Publié par", ["Équipe Soudan"]),
    ],
}
WEEKLY_HEADER = [
    "Date", "Time", "State", "Locality", "Settlement", "Narrative of Precise Location", "Latitude", "Longitude",
    "Narrative", "Actor 1 (Perpetrator 2)", "Act 2", "Humanitarian Involved? (Y/N)", "ID",
]
WEEKLY_ROWS = [
    [datetime(2026, 10, 19), time(14, 30), "North Darfur", "El Fasher", "El Fasher", None, 13.6279, 25.3494,
     "A drone strike hit a market in El Fasher. Three civilians were killed and 12 were injured.", "Unknown", "Drone strike", "No", "SYN:10001A01"],
    [datetime(2026, 10, 21), None, "Khartoum", "Omdurman", "Omdurman", None, 15.6445, 32.4777,
     "Armed men robbed an NGO vehicle in Omdurman.", "Unknown", "Robbery", "Yes", "SYN:10002A02"],
    [datetime(2026, 10, 22), None, "South Darfur", "Nyala", "Nyala", "Near the fuel depot", 12.0489, 24.8807,
     "Shelling damaged a fuel depot in Nyala. No casualties were reported.", "Unknown", "Shelling", "No", "SYN:10003A03"],
    [datetime(2026, 10, 6), None, "Kassala", "Kassala", "Kassala", None, 15.451, 36.4,
     "Armed men robbed an NGO vehicle in Omdurman.", "Unknown", "Robbery", "Yes", "SYN:10004A04"],
]


def weekly_excel(header: list, rows: list[list]) -> bytes:
    workbook = Workbook()
    incidents = workbook.worksheets[0]
    for row in ([BANNER], [], header, *rows):
        incidents.append(row)
    workbook.create_sheet("Acronyms").append(["NGO", "Non-governmental organisation"])
    out = io.BytesIO()
    workbook.save(out)
    return out.getvalue()


WEEKLY_LIST = {
    "date": datetime(2026, 10, 26, 6, 0, tzinfo=UTC),
    "subject": "Sudan: weekly incident list",
    "banner": "WEEKLY INCIDENT LIST",
    "sections": [("Summary", ["The attached file lists 4 incidents recorded between 19 and 25 October 2026."])],
    "excel": (WEEKLY_HEADER, WEEKLY_ROWS),
}
MONTHLY_REPORT = {
    "date": datetime(2026, 11, 2, 6, 0, tzinfo=UTC),
    "subject": "Sudan: monthly report, October 2026",
    "banner": "MONTHLY REPORT",
    "sections": [("Overview", ["Forty incidents affected NGOs in October 2026, more than in September."])],
}
REPORT = {
    "date": datetime(2026, 10, 24, 9, 0, tzinfo=UTC),
    "subject": "SUDAN – WHITE NILE: Crime",
    "banner": "REPORT",
    "reference": "SDN/WhiteNile/IR/20262410/R1",
    "sections": [
        ("Location", ["Republic of Sudan, White Nile, Kosti", "View on", "map", "13.1600, 32.6600"]),
        ("Incident", ["Crime"]),
        ("Date & Time", ["24/10/2026 08:00"]),
        ("Information", [
            "On 22 October, armed men robbed an NGO warehouse in Kosti, White Nile State. One guard was injured.",
            "On 23 October, gunmen stopped a truck near Rabak, White Nile State. No casualties were reported.",
        ]),
        ("Analysis", ["Robberies of NGO premises have increased in White Nile."]),
        ("Advice", ["NGOs should reinforce guard shifts at warehouses."]),
        ("Issued by", ["Sudan Security Team"]),
    ],
}
HEADING_FIXTURES = {
    "08_report_correction": CORRECTION,
    "09_alert": ALERT,
    "10_alert_update": ALERT_UPDATE,
    "11_alert_update_fr": ALERT_UPDATE_FR,
    "12_weekly_list": WEEKLY_LIST,
    "13_monthly_report": MONTHLY_REPORT,
    "14_report": REPORT,
}


def _fields(r: dict) -> list[tuple[str, str | list[str] | None]]:
    fields: list[tuple[str, str | list[str] | None]] = [
        ("LOCATION", r["location"]),
        ("INCIDENT TYPE", r["incident_type"]),
        ("DATE & TIME", r["report_datetime"]),
        ("INFORMATION", r["information"]),
        ("ANALYSIS", r["analysis"]),
        ("ADVICE", r["advice"]),
        ("ISSUED BY", r["issued_by"]),
    ]
    if r["serial"] is not None:
        fields.append((r["serial_label"], r["serial"]))
    return fields


def _plain(r: dict) -> str:
    lines = [f"{BANNER}. This report is for the exclusive use of partners and must not be shared outside your organisation",
             "[https://security-reports.example/assets/img/report.png]", "  REPORT", f"     {r['severity']}"]
    for label, value in _fields(r):
        lines.append(label)
        if label == "ADVICE":
            lines += ["Based on the above, the following is recommended:", ""]
            lines += [f"  *   {a}" for a in value]
        elif isinstance(value, list):
            lines.append("\n\n".join(value))
        else:
            lines.append(value)
    lines.append(FOOTER)
    return "\n".join(lines) + "\n"


def _html(r: dict) -> str:
    rows = []
    for label, value in _fields(r):
        if label == "ADVICE":
            items = "".join(f"<li>{html.escape(a)}&nbsp;</li>" for a in value)
            cell = f"<p><span>Based on the above, the following is recommended: &nbsp;</span></p><ul>{items}</ul>"
        elif isinstance(value, list):
            cell = "".join(f"<p><span>{html.escape(p)}&nbsp;</span></p>" for p in value)
        else:
            cell = html.escape(value)
        rows.append(f"<tr><td><div><b>{html.escape(label)}</b></div></td><td><div>{cell}</div></td></tr>")
    return (
        "<html><body><table><tbody>\n"
        f'<tr><td style="background-color: rgb(83, 118, 182); color: white;"><div>{BANNER}. This report is for the exclusive use of partners</div></td></tr>\n'
        '<tr><td><table cellspacing="0" cellpadding="0"><tbody><tr>\n'
        '<td><img src="https://security-reports.example/assets/img/report.png"></td>\n'
        f"<td><div><b>&nbsp;&nbsp;REPORT</b></div><div><b>&nbsp;&nbsp;&nbsp;&nbsp;&nbsp;{html.escape(r['severity'])}</b></div></td>\n"
        "</tr></tbody></table></td></tr>\n"
        f'<tr><td><table cellspacing="0" cellpadding="0"><tbody>{"".join(rows)}</tbody></table></td></tr>\n'
        f"<tr><td><div>{FOOTER}</div></td></tr>\n"
        "</tbody></table></body></html>\n"
    )


def _headings_html(r: dict) -> str:
    reference = f"<div>Reference: <b>{r['reference']}</b></div>" if "reference" in r else ""
    sections = "\n".join(
        f"<h3>{html.escape(heading)}</h3>" + "".join(f"<p>{html.escape(p)}</p>" for p in paragraphs)
        for heading, paragraphs in r["sections"]
    )
    return (
        f"<html><head><style>{STYLE}</style></head><body>\n"
        f"<h1>{html.escape(r['banner'])}</h1>\n{reference}\n{sections}\n<p>{BANNER}</p>\n</body></html>\n"
    )


def build(name: str, r: dict) -> bytes:
    msg = EmailMessage()
    if (auth := r.get("auth", AUTH_PASS)) is not None:
        msg["Authentication-Results"] = auth
    msg["From"] = SENDER
    msg["To"] = RECIPIENT
    msg["Subject"] = "[SYNTHETIC] " + (
        r["subject"] if "subject" in r else f"SECURITY REPORT – {r['subject_place']}: {r['incident_type']}"
    )
    msg["Date"] = format_datetime(r["date"])
    msg["Message-ID"] = f"<synthetic-{name}@security-reports.example>"
    if "sections" in r:
        msg.set_content(_headings_html(r), subtype="html", cte="8bit")
    elif r.get("html_only"):
        msg.set_content(_html(r), subtype="html", cte="base64")
    else:
        msg.set_content(_plain(r), cte="base64")
        msg.add_alternative(_html(r), subtype="html", cte="base64")
    if "excel" in r:
        msg.add_attachment(
            weekly_excel(*r["excel"]), maintype="application",
            subtype="vnd.openxmlformats-officedocument.spreadsheetml.sheet", filename="weekly_incident_list.xlsx",
        )
    return msg.as_bytes()


if __name__ == "__main__":
    for name, report in (FIXTURES | HEADING_FIXTURES).items():
        (OUT / f"{name}.eml").write_bytes(build(name, report))
        print(f"wrote {name}.eml")
