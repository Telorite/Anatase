#!/usr/bin/env python3
"""Archive-only PG vs staged Turso differential over existing local Bot API mock.

Build the library test binary with --features turso-ops, pass its exact path
and a disposable local PostgreSQL DSN; never use production credentials.
This is NOT a successful full Turso bot deployment or worker/polling gate.
"""
import argparse
import os
import subprocess
import threading
from http.server import ThreadingHTTPServer
from urllib.parse import urlparse

from e2e_mock_gate import MockBotApi, make_handler, BOT_ID, pg_env, psql_prefix

CHAT = -1002
USER = 8987001
ACTOR = 8987002
VOTER = 8987003
DATE = 1700000000
PID = "mock-archive-replay-poll"


def user(uid, name):
    return {"id": uid, "is_bot": False, "first_name": name}


def chat(cid=CHAT):
    return {"id": cid, "type": "supergroup", "title": "Synthetic archive mock"}


def msg(mid, text=None, date=DATE, cid=CHAT):
    out = {"message_id": mid, "date": date, "chat": chat(cid), "from": user(USER, "Sender")}
    if text is not None:
        out["text"] = text
    return out


def poll(count):
    return {"id": PID, "question": "Synthetic poll", "type": "regular",
            "is_anonymous": False, "is_closed": False,
            "allows_multiple_answers": True, "allows_revoting": True,
            "total_voter_count": count,
            "options": [{"persistent_id": "p0", "text": "Zero", "voter_count": count},
                        {"persistent_id": "p1", "text": "One", "voter_count": 0}]}


def answer(choice):
    return {"poll_answer": {"poll_id": PID, "user": user(VOTER, "Voter"),
                            "option_ids": [choice], "option_persistent_ids": [f"p{choice}"]}}


def reaction(emoji, date, cid=CHAT):
    return {"message_reaction": {"chat": chat(cid), "message_id": 510,
                                 "user": user(ACTOR, "Reactor"), "date": date,
                                 "old_reaction": [], "new_reaction": [{"type": "emoji", "emoji": emoji}]}}


def member(old, new, date):
    return {"chat_member": {"chat": chat(), "from": user(ACTOR, "Reactor"), "date": date,
                            "old_chat_member": {"user": user(USER, "Sender"), "status": old},
                            "new_chat_member": {"user": user(USER, "Sender"), "status": new}}}


def cases():
    # Pending standalone poll events precede parent; then stale/edit and
    # exact semantic duplicates, unmanaged traffic, restart crash windows.
    return [
        {"message": msg(510, "before edit")},
        {"edited_message": {**msg(510, "after edit"), "edit_date": DATE + 2}},
        {"edited_message": {**msg(510, "stale edit"), "edit_date": DATE + 1}},
        member("left", "member", DATE + 3),
        reaction("👍", DATE + 4),
        reaction("👍", DATE + 4),  # different update ID, same event key
        {"message_reaction_count": {"chat": chat(), "message_id": 510, "date": DATE + 5,
                                     "reactions": [{"type": {"type": "emoji", "emoji": "👍"}, "total_count": 3}]}},
        answer(0),
        {"poll": poll(2)},
        {"message": {**msg(511), "from": {"id": BOT_ID, "is_bot": True, "first_name": "Mock"}, "poll": poll(0)}},
        answer(1),
        {"poll": poll(5)},
        member("member", "left", DATE + 6),
        {"message": msg(590, "unmanaged", cid=CHAT - 1)},
        reaction("👎", DATE + 7, cid=CHAT - 1),
        # Last two rows are registered in durable inbox before simulated
        # restart: one before persistence and one after persistence.
        {"message": msg(512, "pending before commit")},
        {"message": msg(513, "pending after commit")},
        # Separate native-only negative test: URL evidence writer is not
        # migrated. Must remain pending rather than silently drop effects.
        {"message": {**msg(514, "https://example.test/"), "entities": [
            {"type": "url", "offset": 0, "length": len("https://example.test/")}
        ]}},

    ]

def combined_cases():
    cid = -1004242
    when = 1767225700
    pid = "combined-mock-native-poll"
    new_poll = lambda count: {**poll(count), "id": pid}
    new_answer = lambda choice: {"poll_answer": {
        "poll_id": pid, "user": user(VOTER, "Voter"),
        "option_ids": [choice], "option_persistent_ids": [f"p{choice}"],
    }}
    return [
        {"message": msg(9902, "combined live content", date=when, cid=cid)},
        {"edited_message": {**msg(9902, "combined edited content", date=when, cid=cid), "edit_date": when+1}},
        {"message_reaction": {"chat": chat(cid), "message_id": 9902, "user": user(ACTOR, "Reactor"),
                              "date": when+2, "old_reaction": [], "new_reaction": [{"type":"emoji","emoji":"👍"}]}},
        {"message_reaction": {"chat": {"id":cid,"type":"supergroup"}, "message_id":101,
                              "user": user(7002,"Demo"), "date":1767225600, "old_reaction":[],
                              "new_reaction":[{"type":"emoji","emoji":"👍"},{"type":"custom_emoji","custom_emoji_id":"90071992547409931234"}]}},
        {"message_reaction_count": {"chat": chat(cid), "message_id":9902,"date":when+3,
                                    "reactions":[{"type":{"type":"emoji","emoji":"👍"},"total_count":7}]}},
        {"chat_member":{"chat":chat(cid),"from":user(7003,"Actor"),"date":1767225600,
                        "old_chat_member":{"status":"left","user":user(7002,"Demo")},
                        "new_chat_member":{"status":"member","user":user(7002,"Demo")}}},
        new_answer(0),
        {"poll":new_poll(3)},
        {"message":{**msg(9903,date=when,cid=cid),"from":{"id":BOT_ID,"is_bot":True,"first_name":"Mock"},"poll":new_poll(0)}},
        new_answer(1),
        {"poll":new_poll(5)},
        # A real membership service message is not ordinary authored
        # content; native service-message observation remains unported.
        {"message":{**msg(9904,date=when+4,cid=cid),"new_chat_members":[user(900112,"Synthetic join")]}},
    ]


def prepare_combined_pg(test_binary, fixture_dir, with_url=False, with_derived=False):
    # Independent actual PG oracle from the same authoritative source SQL
    # fixture. psql runs each statement with its true transaction semantics
    # (including explicit rollback sequence reservations).
    subprocess.run([test_binary,"mock_archive_combined_seed_pg","--ignored","--nocapture"],
                   env={**os.environ,"RUST_MIN_STACK":"8388608"},check=True,timeout=120)
    from pathlib import Path
    fixture_dir=Path(fixture_dir)
    fixtures = ["source_fixture.sql", "reaction_source_fixture.sql",
                "membership_source_fixture.sql", "combined_archive_typed_pending_fixture.sql"]
    if with_url:
        fixtures.append("combined_url_source_fixture.sql")
    if with_derived:
        fixtures.append("combined_qr_gemma2_source_fixture.sql")
    for name in fixtures:
        sql=(fixture_dir/name).read_text()
        subprocess.run(psql_prefix()+["-X","-v","ON_ERROR_STOP=1",
                       "-U",pg_env()["PGUSER"],"-d","archive_mock_fixture","-f","-"],
                       input=sql,text=True,env=pg_env(),check=True,timeout=120,capture_output=True)



def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--test-binary", required=True)
    parser.add_argument("--scenario", choices=("fresh","combined","combined-url","combined-qr-gemma2"), default="fresh")
    parser.add_argument("--fixture-dir", help="exact source SQL fixture directory for combined imported artifact")
    parser.add_argument("--rounds", type=int, default=3, choices=range(1, 101),
                        metavar="1..100", help="repeat complete HTTP redelivery and state checks")
    args = parser.parse_args()
    dsn = os.environ.get("TEST_DATABASE_URL", "")
    parsed = urlparse(dsn)
    if parsed.hostname not in ("127.0.0.1", "localhost", "::1") or parsed.path != "/archive_mock_fixture":
        raise SystemExit("TEST_DATABASE_URL must be a dedicated loopback archive_mock_fixture database")
    if args.scenario in ("combined", "combined-url", "combined-qr-gemma2"):
        if not args.fixture_dir or not os.environ.get("TEST_TURSO_COMBINED_ARCHIVE_PATH"):
            raise SystemExit("combined requires --fixture-dir and TEST_TURSO_COMBINED_ARCHIVE_PATH")
        prepare_combined_pg(args.test_binary,args.fixture_dir,args.scenario in ("combined-url","combined-qr-gemma2"),args.scenario=="combined-qr-gemma2")
    updates = combined_cases() if args.scenario in ("combined","combined-url","combined-qr-gemma2") else cases()
    if args.scenario in ("combined-url","combined-qr-gemma2"):
        updates[0]["message"]["text"] = "combined live link"
        updates[0]["message"]["entities"] = [
            {"type":"text_link","offset":14,"length":4,"url":"https://example.com/synthetic"}
        ]
    if args.scenario=="combined-qr-gemma2":
        # Actual typed imported photo revision plus a new typed photo through
        # the same production graph. Worker features remain disabled.
        cid=-1004242
        def photo_message(mid, date, caption, uid):
            value=msg(mid,date=date,cid=cid)
            value.pop("text",None)
            value["caption"]=caption
            value["photo"]=[{"file_id":f"synthetic-{uid}","file_unique_id":uid,"width":64,"height":64}]
            return value
        edited=photo_message(203,1767225602,"revised photo https://example.com/synthetic203","new-photo-203")
        edited["from"]=user(7002,"Demo")
        edited["edit_date"]=1767225800
        incoming=photo_message(9906,1767225801,"new photo https://example.com/synthetic9906","new-photo-9906")
        # Deliberately unsupported unversioned edit: selected derived route
        # must preserve the newer archived revision and leave inbox pending.
        invalid=photo_message(203,1767225602,"unversioned replacement","unversioned-203")
        invalid["from"]=user(7002,"Demo")
        updates=updates[:-1]+[{"edited_message":edited},{"message":incoming},{"edited_message":invalid}]+updates[-1:]
    mock = MockBotApi()
    for event in updates:
        mock.enqueue(event)
    server = ThreadingHTTPServer(("127.0.0.1", 0), make_handler(mock))
    server_thread = threading.Thread(target=server.serve_forever, daemon=True)
    server_thread.start()
    env = {**os.environ,
           "TEST_TELEGRAM_MOCK_URL": f"http://127.0.0.1:{server.server_address[1]}/",
           "TEST_TELEGRAM_MOCK_EXPECTED_UPDATES": str(len(updates)),
           "TEST_TELEGRAM_MOCK_REDELIVERY_ROUNDS": str(args.rounds),
           "TEST_TURSO_COMBINED_URL": "1" if args.scenario in ("combined-url","combined-qr-gemma2") else "0",
           "TEST_TURSO_COMBINED_DERIVED": "1" if args.scenario=="combined-qr-gemma2" else "0",
           "RUST_MIN_STACK": "33554432" if args.scenario in ("combined","combined-url","combined-qr-gemma2") else "8388608"}
    try:
        result = subprocess.run(
            [args.test_binary, "mock_archive_combined_import_runtime" if args.scenario in ("combined","combined-url","combined-qr-gemma2")
             else "mock_archive_pg_and_staged_turso", "--ignored", "--nocapture"],
            env=env, timeout=180 + 30 * args.rounds, check=False,
        )
        if result.returncode:
            return result.returncode
        with mock.lock:
            methods = [method.lower() for method, _, _ in mock.effects]
            assert mock.get_updates_calls >= 1 + args.rounds, "mock HTTP transport/restart did not execute"
            assert "getme" in methods, "identity was not read from mock"
            assert set(methods) <= {"getme", "getupdates"}, f"unexpected mock effects: {methods}"
        print(f"mock archive: {len(updates)} updates, {args.rounds} redelivery rounds, bot {BOT_ID}, HTTP calls={methods}", flush=True)
        return result.returncode
    finally:
        server.shutdown()
        server.server_close()
        server_thread.join()


if __name__ == "__main__":
    raise SystemExit(main())
