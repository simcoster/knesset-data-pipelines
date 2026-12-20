"""Render the public committee and meeting HTML pages from Postgres and publish them.

The legacy datapackage-pipelines jobs build these pages from CSV files on the
shared data volume. The Knesset dataservice loaders now write Postgres, which is
what Redash reads, and no longer refresh that volume. This task reads the
Postgres tables directly and uploads the rendered pages to the site bucket.
"""
import csv
import datetime
import io
import os
import socket
from collections import defaultdict

import requests
from jinja2 import Environment, FileSystemLoader, select_autoescape
from ruamel import yaml
from sqlalchemy import text

from .. import config, db


COMMITTEE_DETAIL_URL = "committees/{committee_id}.html"
MEETING_URL = "meetings/{}/{}/{}.html"
MEMBER_URL = "members/{member_id}.html"
COMMITTEE_LIST_KNESSET_URL = "committees/knesset-{num}.html"
COMMITTEES_INDEX_URL = "committees/index.html"

MK_PHOTO_MALE = "https://oknesset.org/static/img/Male_portrait_placeholder_cropped.jpg"
MK_PHOTO_FEMALE = "https://oknesset.org/static/img/Female_portrait_placeholder_cropped.jpg"
HIDE_MEETING_IDS = {2072396, 568058, 543222}
PROTOCOL_BASE_URL = "https://storage.googleapis.com/knesset-data-pipelines/data/committees"
DIST_BUCKET = "knesset-data-pipelines"
DIST_PREFIX = "data/dist"


def _repo_root():
    return config.KNESSET_DATA_PIPELINES_ROOT_DIR


def _output_dir():
    return os.environ.get("COMMITTEES_DIST_OUTPUT") or os.path.join(
        config.KNESSET_PIPELINES_DATA_PATH, "committees", "dist", "airflow_dist"
    )


def _as_datetime(value):
    if value is None or isinstance(value, datetime.datetime):
        if isinstance(value, datetime.datetime) and value.tzinfo is not None:
            return value.replace(tzinfo=None)
        return value
    if isinstance(value, datetime.date):
        return datetime.datetime.combine(value, datetime.time())
    text_value = str(value).replace("T", " ")
    for fmt in ("%Y-%m-%d %H:%M:%S", "%Y-%m-%d %H:%M:%S.%f", "%Y-%m-%d"):
        try:
            return datetime.datetime.strptime(text_value[:26], fmt)
        except ValueError:
            continue
    return None


def _row_dict(row):
    data = dict(row)
    for key, value in list(data.items()):
        if isinstance(value, datetime.datetime) and value.tzinfo is not None:
            data[key] = value.replace(tzinfo=None)
    return data


def _fetch_all(conn, sql):
    return [_row_dict(row) for row in conn.execute(text(sql)).mappings()]


def _table_exists(conn, table_name):
    found = conn.execute(
        text("select 1 from information_schema.tables where table_name = :name"),
        {"name": table_name},
    ).first()
    return found is not None


def _load_schema(spec_path, pipeline_name):
    with open(spec_path, encoding="utf-8") as spec_file:
        spec = yaml.safe_load(spec_file)
    fields = spec[pipeline_name]["dataservice-parameters"]["fields"]
    return {
        "fields": [
            {
                "name": name,
                "description": (meta.get("description") or "").strip(),
            }
            for name, meta in fields.items()
        ]
    }


def _load_photos():
    path = os.path.join(_repo_root(), "members", "join_mks_extra_details.yaml")
    if not os.path.exists(path):
        return {}
    with open(path, encoding="utf-8") as photo_file:
        loaded = yaml.safe_load(photo_file) or {}
    photos = {}
    for mk_id, details in loaded.items():
        if details and details.get("photo_url"):
            photos[int(mk_id)] = details["photo_url"]
    return photos


def _mk_photo(mk, photos):
    photo = photos.get(int(mk["mk_individual_id"]))
    if photo:
        return photo
    if mk.get("GenderDesc") == "זכר":
        return MK_PHOTO_MALE
    return MK_PHOTO_FEMALE


def load_site_data(committee_id=None):
    engine = db.get_db_engine()
    with engine.connect() as conn:
        committees = _fetch_all(conn, 'select * from committees_kns_committee')
        sessions = _fetch_all(conn, 'select * from committees_kns_committeesession_dataservice')
        items = _fetch_all(conn, 'select "CommitteeSessionID", "Name", "ItemID", "ItemTypeID", "Ordinal" from committees_kns_cmtsessionitem')
        people = _fetch_all(conn, 'select * from members_kns_person')
        positions = _fetch_all(conn, 'select * from members_kns_persontoposition')
        site_codes = _fetch_all(conn, 'select "KnsID", "SiteId" from members_kns_mksitecode')
        protocols = []
        if _table_exists(conn, "committees_parsed_document_committee_sessions"):
            protocols = _fetch_all(
                conn,
                'select "CommitteeSessionID", "parts_parsed_filename", "parts_filesize", '
                '"text_parsed_filename", "text_filesize" '
                "from committees_parsed_document_committee_sessions",
            )
        bills = []
        if _table_exists(conn, "bills_kns_bill"):
            bills = _fetch_all(conn, 'select "BillID", "Name", "SubTypeDesc" from bills_kns_bill')

    if committee_id is not None:
        committee_id = int(committee_id)
        committees = [row for row in committees if int(row["CommitteeID"]) == committee_id]
        sessions = [row for row in sessions if int(row["CommitteeID"]) == committee_id]

    committee_schema = _load_schema(
        os.path.join(_repo_root(), "committees", "knesset.source-spec.yaml"),
        "kns_committee",
    )
    session_schema = _load_schema(
        os.path.join(_repo_root(), "committees", "knesset.source-spec.yaml"),
        "kns_committeesession_dataservice",
    )
    return {
        "committees": committees,
        "sessions": sessions,
        "items": items,
        "people": people,
        "positions": positions,
        "site_codes": site_codes,
        "protocols": protocols,
        "bills": bills,
        "committee_schema": committee_schema,
        "session_schema": session_schema,
        "photos": _load_photos(),
    }


def build_members(data):
    site_id_by_person = {}
    for row in data["site_codes"]:
        if row.get("SiteId") and row.get("KnsID"):
            site_id_by_person[int(row["KnsID"])] = int(row["SiteId"])
    positions_by_person = defaultdict(list)
    for row in data["positions"]:
        if row.get("PersonID") is None:
            continue
        positions_by_person[int(row["PersonID"])].append(row)

    members = {}
    for person in data["people"]:
        person_id = int(person["PersonID"])
        mk_id = site_id_by_person.get(person_id, person_id)
        member_positions = []
        knesset_nums = set()
        for position in positions_by_person.get(person_id, []):
            position_id = int(position["PositionID"]) if position.get("PositionID") is not None else None
            committee_id = position.get("CommitteeID")
            member_positions.append({
                "CommitteeID": int(committee_id) if committee_id else None,
                "position_id": position_id,
                "KnessetNum": position.get("KnessetNum"),
            })
            if position_id in (43, 61) and position.get("KnessetNum"):
                knesset_nums.add(int(position["KnessetNum"]))
        first_name = (person.get("FirstName") or "").strip()
        last_name = (person.get("LastName") or "").strip()
        member = {
            "mk_individual_id": mk_id,
            "mk_individual_name": last_name,
            "mk_individual_first_name": first_name,
            "GenderDesc": person.get("GenderDesc"),
            "positions": member_positions,
            "knesset_nums": knesset_nums,
            "full_name": "{} {}".format(first_name, last_name).strip(),
        }
        member["mk_individual_photo"] = _mk_photo(member, data["photos"])
        members[mk_id] = member
    return members


def _committee_members(committee_id, members):
    chosen = {}
    for member in members.values():
        for position in member["positions"]:
            if position.get("CommitteeID") != committee_id:
                continue
            position_id = position.get("position_id")
            if position_id == 41:
                chosen[member["mk_individual_id"]] = dict(member, committee_position="chairperson")
            elif member["mk_individual_id"] not in chosen:
                if position_id in (42, 66):
                    role = "member"
                elif position_id == 67:
                    role = "replacement"
                elif position_id == 663:
                    role = "watcher"
                else:
                    role = "other"
                chosen[member["mk_individual_id"]] = dict(member, committee_position=role)
    return sorted(chosen.values(), key=lambda mk: mk["mk_individual_name"])


def build_meetings(data):
    topics = defaultdict(list)
    item_ids = defaultdict(list)
    item_type_ids = defaultdict(list)
    for item in sorted(data["items"], key=lambda row: (row.get("CommitteeSessionID") or 0, row.get("Ordinal") or 0)):
        session_id = item.get("CommitteeSessionID")
        if session_id is None:
            continue
        session_id = int(session_id)
        if item.get("Name"):
            topics[session_id].append(item["Name"])
        item_ids[session_id].append(item.get("ItemID"))
        item_type_ids[session_id].append(item.get("ItemTypeID"))

    protocols = {}
    for row in data["protocols"]:
        if row.get("CommitteeSessionID") is None:
            continue
        protocols[int(row["CommitteeSessionID"])] = row

    bills = {int(row["BillID"]): row for row in data["bills"] if row.get("BillID") is not None}

    meetings = []
    for session in data["sessions"]:
        if session.get("CommitteeSessionID") is None or session.get("CommitteeID") is None:
            continue
        session_id = int(session["CommitteeSessionID"])
        meeting = dict(session)
        meeting["CommitteeSessionID"] = session_id
        meeting["CommitteeID"] = int(session["CommitteeID"])
        meeting["StartDate"] = _as_datetime(session.get("StartDate"))
        meeting["topics"] = topics.get(session_id, [])
        meeting["item_ids"] = item_ids.get(session_id, [])
        meeting["item_type_ids"] = item_type_ids.get(session_id, [])
        protocol = protocols.get(session_id) or {}
        meeting["parts_parsed_filename"] = protocol.get("parts_parsed_filename")
        meeting["parts_filesize"] = protocol.get("parts_filesize") or 0
        meeting["text_parsed_filename"] = protocol.get("text_parsed_filename")
        meeting["text_filesize"] = protocol.get("text_filesize") or 0
        bill_names = []
        for index, item_type_id in enumerate(meeting["item_type_ids"]):
            if item_type_id == 2 and index < len(meeting["item_ids"]):
                bill = bills.get(meeting["item_ids"][index])
                if bill and bill.get("Name"):
                    bill_names.append(bill["Name"])
        meeting["bill_names"] = bill_names
        meetings.append(meeting)
    return meetings


def _meeting_path(meeting):
    session_id = str(meeting["CommitteeSessionID"])
    return MEETING_URL.format(session_id[0], session_id[1], session_id)


def _meeting_topics(meeting):
    if meeting.get("topics"):
        return ", ".join(meeting["topics"])
    return meeting.get("Note") or ""


def _committee_name(committee):
    return committee.get("CategoryDesc") or committee.get("Name")


def _has_protocol(meeting, speech_part_count):
    return speech_part_count > 1 or (meeting.get("parts_filesize") or 0) > 20


def _page_context(extra):
    now = datetime.datetime.now()
    context = {
        "create_hostname": socket.getfqdn(),
        "create_time": now.strftime("%H:%M"),
        "create_date": now.strftime("%d/%m/%Y"),
        "committeelist_url": COMMITTEES_INDEX_URL,
    }
    context.update(extra)
    return context


def _write_html(output_dir, relative_path, html):
    path = os.path.join(output_dir, relative_path.replace("/", os.sep))
    os.makedirs(os.path.dirname(path), exist_ok=True)
    with open(path, "w", encoding="utf-8") as html_file:
        html_file.write(html)
    return path


def _jinja_env():
    templates = os.path.join(_repo_root(), "committees", "dist", "templates")
    return Environment(loader=FileSystemLoader(templates), autoescape=select_autoescape(["html", "xml"]))


def _download(url, cache_path):
    if os.path.exists(cache_path) and os.path.getsize(cache_path) > 0:
        with open(cache_path, "rb") as cached:
            return cached.read()
    response = requests.get(url, timeout=60)
    if response.status_code != 200:
        return None
    os.makedirs(os.path.dirname(cache_path), exist_ok=True)
    with open(cache_path, "wb") as cached:
        cached.write(response.content)
    return response.content


def _speech_parts(meeting, cache_dir):
    filename = meeting.get("parts_parsed_filename")
    if not filename:
        return []
    content = _download(
        "{}/meeting_protocols_parts/{}".format(PROTOCOL_BASE_URL, filename),
        os.path.join(cache_dir, "parts", filename.replace("/", os.sep)),
    )
    if not content:
        return []
    text_content = content.decode("utf-8")
    reader = csv.reader(io.StringIO(text_content))
    rows = list(reader)
    if rows and rows[0][:2] == ["header", "body"]:
        rows = rows[1:]
    parts = []
    for order, row in enumerate(rows):
        if not row:
            header, body = "", ""
        elif len(row) >= 2:
            header, body = row[0], row[1]
        else:
            header, body = "", str(row[0])
        parts.append({"order": order, "id": order, "header": header, "body": body})
    return parts


def _protocol_text(meeting, cache_dir):
    filename = meeting.get("text_parsed_filename")
    if not filename:
        return ""
    content = _download(
        "{}/meeting_protocols_text/{}".format(PROTOCOL_BASE_URL, filename),
        os.path.join(cache_dir, "text", filename.replace("/", os.sep)),
    )
    if not content:
        return ""
    return content.decode("utf-8")


def _attended_members(meeting, members, protocol_text):
    if not protocol_text:
        return []
    attended = []
    knesset_num = meeting.get("KnessetNum")
    for member in members.values():
        if knesset_num and int(knesset_num) not in member["knesset_nums"]:
            continue
        if member["full_name"] and member["full_name"] in protocol_text:
            attended.append(member)
    return sorted(attended, key=lambda mk: mk["mk_individual_name"])


def render_site(data, output_dir, render_meetings=True, render_index=True):
    os.makedirs(output_dir, exist_ok=True)
    cache_dir = os.path.join(output_dir, "_cache")
    env = _jinja_env()
    members = build_members(data)
    meetings = build_meetings(data)
    committees = {}
    for committee in data["committees"]:
        committee = dict(committee)
        committee["CommitteeID"] = int(committee["CommitteeID"])
        committee["meetings"] = []
        committees[committee["CommitteeID"]] = committee

    meetings_by_committee = defaultdict(list)
    speech_counts = {}
    written = []
    meeting_template = env.get_template("committeemeeting_detail.html")
    for meeting in meetings:
        committee = committees.get(meeting["CommitteeID"])
        if committee is None or meeting.get("StartDate") is None:
            continue
        speech_parts = []
        attended = []
        if render_meetings and meeting["CommitteeSessionID"] not in HIDE_MEETING_IDS:
            speech_parts = _speech_parts(meeting, cache_dir)
            attended = _attended_members(meeting, members, _protocol_text(meeting, cache_dir))
        speech_counts[meeting["CommitteeSessionID"]] = len(speech_parts)
        meetings_by_committee[meeting["CommitteeID"]].append(meeting)
        if not render_meetings:
            continue
        hidden = meeting["CommitteeSessionID"] in HIDE_MEETING_IDS
        context = _page_context({
            "topics": meeting["topics"],
            "note": meeting.get("Note"),
            "meeting_datestring": meeting["StartDate"].strftime("%d/%m/%Y"),
            "member_url": MEMBER_URL,
            "meeting_id": meeting["CommitteeSessionID"],
            "source_meeting_schema": data["session_schema"],
            "source_meeting_row": meeting,
            "source_committee_schema": data["committee_schema"],
            "source_committee_row": committee,
            "hidden_meeting": hidden,
            "speech_parts": [] if hidden else speech_parts,
            "speech_part_body": lambda speech_part: (speech_part.get("body") or "").replace("\n", "<br/>"),
            "attended_mks": attended,
            "title": "ישיבה של {} בתאריך {}".format(committee.get("Name"), meeting["StartDate"].strftime("%d/%m/%Y")),
            "committee_name": committee.get("Name"),
            "committee_url": COMMITTEE_DETAIL_URL.format(committee_id=committee["CommitteeID"]),
            "knesset_num": committee.get("KnessetNum"),
            "committeelist_knesset_url": COMMITTEE_LIST_KNESSET_URL.format(num=committee.get("KnessetNum")),
        })
        written.append(_write_html(output_dir, _meeting_path(meeting), meeting_template.render(context)))

    committee_template = env.get_template("committee_detail.html")
    committees_by_knesset = defaultdict(list)
    for committee in committees.values():
        committee_meetings = sorted(
            meetings_by_committee.get(committee["CommitteeID"], []),
            key=lambda meeting: meeting["StartDate"],
            reverse=True,
        )
        meeting_contexts = []
        for meeting in committee_meetings:
            meeting_contexts.append({
                "date_string": meeting["StartDate"].strftime("%d/%m/%Y"),
                "url": _meeting_path(meeting),
                "title": _meeting_topics(meeting),
                "is_future_meeting": meeting["StartDate"] > datetime.datetime.now(),
                "has_protocol": _has_protocol(meeting, speech_counts.get(meeting["CommitteeSessionID"], 0)),
            })
        context = _page_context({
            "source_committee_row": committee,
            "source_committee_schema": data["committee_schema"],
            "name": _committee_name(committee),
            "meetings": meeting_contexts,
            "knesset_num": committee.get("KnessetNum"),
            "committeelist_knesset_url": COMMITTEE_LIST_KNESSET_URL.format(num=committee.get("KnessetNum")),
            "member_url": MEMBER_URL,
            "mks": _committee_members(committee["CommitteeID"], members),
        })
        written.append(_write_html(
            output_dir,
            COMMITTEE_DETAIL_URL.format(committee_id=committee["CommitteeID"]),
            committee_template.render(context),
        ))
        committees_by_knesset[committee.get("KnessetNum")].append({
            "id": committee["CommitteeID"],
            "name": _committee_name(committee),
            "url": COMMITTEE_DETAIL_URL.format(committee_id=committee["CommitteeID"]),
            "num_meetings": len(committee_meetings),
        })

    list_template = env.get_template("committee_list.html")
    index_rows = []
    for knesset_num, knesset_committees in committees_by_knesset.items():
        if knesset_num is None:
            continue
        written.append(_write_html(
            output_dir,
            COMMITTEE_LIST_KNESSET_URL.format(num=knesset_num),
            list_template.render(_page_context({
                "committees": sorted(knesset_committees, key=lambda row: row["name"] or ""),
                "knesset_num": knesset_num,
            })),
        ))
        index_rows.append({
            "num": knesset_num,
            "url": COMMITTEE_LIST_KNESSET_URL.format(num=knesset_num),
            "num_committees": len(knesset_committees),
            "num_meetings": sum(row["num_meetings"] for row in knesset_committees),
        })

    # A single-committee run must not replace the full index with one committee.
    if render_index:
        index_template = env.get_template("committees_index.html")
        written.append(_write_html(
            output_dir,
            COMMITTEES_INDEX_URL,
            index_template.render(_page_context({
                "knesset_nums": sorted(index_rows, key=lambda row: row["num"], reverse=True),
            })),
        ))
    return written


def upload_pages(paths, output_dir):
    from google.cloud import storage

    client = storage.Client()
    bucket = client.bucket(DIST_BUCKET)
    uploaded = 0
    for path in paths:
        relative = os.path.relpath(path, output_dir).replace(os.sep, "/")
        blob = bucket.blob("{}/{}".format(DIST_PREFIX, relative))
        try:
            blob.upload_from_filename(path, content_type="text/html; charset=utf-8", predefined_acl="publicRead")
        except Exception:
            blob.upload_from_filename(path, content_type="text/html; charset=utf-8")
        uploaded += 1
    return uploaded


def main(committee_id=None, skip_upload=False, skip_meetings=False):
    committee_id = committee_id or os.environ.get("COMMITTEES_DIST_COMMITTEE_ID")
    output_dir = _output_dir()
    print("loading committee site data from postgres")
    data = load_site_data(committee_id=committee_id)
    print("committees: {}".format(len(data["committees"])))
    print("sessions: {}".format(len(data["sessions"])))
    paths = render_site(
        data,
        output_dir,
        render_meetings=not skip_meetings,
        render_index=committee_id is None,
    )
    print("rendered {} pages into {}".format(len(paths), output_dir))
    if skip_upload or os.environ.get("COMMITTEES_DIST_SKIP_UPLOAD") == "1":
        print("skipping upload")
        return
    uploaded = upload_pages(paths, output_dir)
    print("uploaded {} pages to gs://{}/{}".format(uploaded, DIST_BUCKET, DIST_PREFIX))
