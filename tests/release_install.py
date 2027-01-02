"""Проверки installer-а в temp dirs, без доступа к production путям."""
import os
from pathlib import Path
import subprocess
import tempfile
import textwrap
import unittest

SCRIPT = Path(__file__).resolve().parents[1] / "scripts/install_release_binaries.sh"
BUNDLE = SCRIPT.with_name("release_bundle.sh")
PRIVACY_POLICY = SCRIPT.with_name("set_privacy_mode_observe.sh")
STARTUP_VERIFY_POLICY = SCRIPT.with_name("set_startup_verify_mode.sh")
WORKFLOW = SCRIPT.parents[1] / ".github/workflows/release.yml"
BINARIES = ("tg_ai_bot_teloxide", "nedonews_mcp_http", "chat_db_mcp",
            "probe_new_user_audit", "spam_cascade", "spam_decision", "retry_pending_comments", "reconcile_comment_delivery", "backfill_rich_messages",
            "backfill_post_history_embeddings", "backfill_audit_embeddings",
            "backfill_chat_embeddings",
            "import_telegram_export", "migrate", "provision_mcp_instance_scope",
            "generate_mcp_db_manifest", "validate_instance_config", "probe_ask_route")


class ReleaseInstall(unittest.TestCase):
    def setUp(self):
        self.temp = tempfile.TemporaryDirectory()
        self.root = Path(self.temp.name)
        self.env = {**os.environ, "NEDOBOT_RELEASE_ROOT": str(self.root / "opt"),
                    "NEDOBOT_RELEASE_LOCK": str(self.root / "release.lock"),
                    "NEDOBOT_BACKUP_ROOT": str(self.root / "backups"),
                    "NEDOBOT_CONFIG_ROOT": str(self.root / "etc")}
        config = self.root / "etc"
        config.mkdir()
        for profile in ("llm_profiles.toml", "pvo-llm_profiles.toml"):
            (config / profile).write_text(f"synthetic {profile}")
        self.destinations = [self.root / "opt" / instance / "target/release"
                             for instance in ("tg-ai-bot-teloxide", "nedobot-pvo")]
        for destination in self.destinations:
            destination.mkdir(parents=True)
            env_file = destination.parent.parent / ".env"
            env_file.write_text(f"synthetic {destination.parent.parent.name}")
            env_file.chmod(0o640)
            for binary in BINARIES:
                (destination / binary).write_text("old")
                (destination / binary).chmod(0o755)
        self.addCleanup(self.temp.cleanup)

    def stage(self, name):
        stage = self.root / name
        stage.mkdir()
        for binary in BINARIES:
            path = stage / binary
            path.write_text(name * 10000)
            path.chmod(0o755)
        return stage

    def invoke(self, stage, *args):
        return subprocess.run(["bash", str(SCRIPT), str(stage), *args], env=self.env,
                              capture_output=True, check=False)

    def restore(self, backup):
        return subprocess.run(["bash", str(SCRIPT), "--restore", str(backup)], env=self.env,
                              capture_output=True, check=False)

    def backups(self):
        # The durable journal.log deliberately survives partial-backup
        # cleanup; only release.* directories are install backups.
        return sorted(p for p in (self.root / "backups").iterdir() if p.is_dir())

    def the_backup(self):
        backup, = self.backups()
        return backup

    def test_bundle_matches_installer_after_staging_and_mode_loss(self):
        build = self.stage("built")
        bundle = self.root / "bundle"
        subprocess.run(["bash", str(BUNDLE), "pack", str(build), str(bundle)], check=True)
        for path in bundle.iterdir():
            path.chmod(0o644)
        verify = ["bash", str(bundle / "release_bundle.sh"), "verify", str(bundle)]
        subprocess.run(verify, check=True)
        self.assertEqual(self.invoke(bundle).returncode, 0)
        for destination in self.destinations:
            self.assertEqual((destination / "spam_decision").read_bytes(),
                             (build / "spam_decision").read_bytes())
        (bundle / "spam_decision").unlink()
        # Even a valid checksum file for a shortened bundle cannot bypass inventory.
        sums = bundle / "SHA256SUMS"
        sums.write_text("".join(line for line in sums.read_text().splitlines(keepends=True)
                                if not line.rstrip().endswith("  spam_decision")))
        result = subprocess.run(verify, capture_output=True, check=False)
        self.assertNotEqual(result.returncode, 0)
        self.assertIn(b"does not match installer inventory", result.stderr)

    def test_verified_backup_can_restore_both_previous_installations(self):
        stage = self.stage("candidate")
        original_inodes = {
            path: path.stat().st_ino
            for destination in self.destinations
            for path in (destination / binary for binary in BINARIES)
        }
        result = self.invoke(stage, "--backup")
        self.assertEqual(result.returncode, 0, result.stderr)
        backup = self.the_backup()
        subprocess.run(["sha256sum", "-c", "SHA256SUMS"], cwd=backup,
                       check=True, capture_output=True)
        self.assertEqual(backup.stat().st_mode & 0o777, 0o700)
        for destination in self.destinations:
            instance = destination.parents[1].name
            for binary in BINARIES:
                installed = destination / binary
                self.assertEqual(installed.read_bytes(), (stage / binary).read_bytes())
                self.assertEqual(installed.stat().st_ino, (stage / binary).stat().st_ino)
                self.assertEqual((backup / instance / binary).read_text(), "old")
                self.assertEqual(
                    (backup / instance / binary).stat().st_ino,
                    original_inodes[destination / binary],
                )
                env_file = destination.parent.parent / ".env"
                self.assertEqual((backup / instance / ".env").read_text(),
                                 f"synthetic {instance}")
                self.assertEqual((backup / instance / ".env").stat().st_mode & 0o777, 0o640)
                env_file.write_text("changed after backup")
        for profile in ("llm_profiles.toml", "pvo-llm_profiles.toml"):
            self.assertEqual((backup / profile).stat().st_mode & 0o777, 0o600)
            self.assertEqual((backup / profile).read_bytes(),
                             (self.root / "etc" / profile).read_bytes())
        restored = self.restore(backup)
        self.assertEqual(restored.returncode, 0, restored.stderr)
        for destination in self.destinations:
            instance = destination.parents[1].name
            for binary in BINARIES:
                self.assertEqual((destination / binary).read_text(), "old")
            env_file = destination.parent.parent / ".env"
            self.assertEqual(env_file.read_text(), f"synthetic {instance}")
            self.assertEqual(env_file.stat().st_mode & 0o777, 0o640)

    def test_backup_failure_changes_neither_instance(self):
        (self.root / "etc" / "pvo-llm_profiles.toml").unlink()
        self.assertNotEqual(self.invoke(self.stage("candidate"), "--backup").returncode, 0)
        self.assertEqual(self.backups(), [])
        # The failure itself is journaled durably in the backups root.
        journal = self.root / "backups" / "journal.log"
        self.assertTrue(journal.is_file())
        self.assertIn("install_started", journal.read_text())
        for destination in self.destinations:
            self.assertEqual((destination / "tg_ai_bot_teloxide").read_text(), "old")

    def test_rollback_rejects_corrupt_backup_before_changing_installation(self):
        result = self.invoke(self.stage("candidate"), "--backup")
        self.assertEqual(result.returncode, 0, result.stderr)
        backup = self.the_backup()
        (backup / "tg-ai-bot-teloxide" / "tg_ai_bot_teloxide").write_text("corrupt")
        restore = self.restore(backup)
        self.assertNotEqual(restore.returncode, 0)
        for destination in self.destinations:
            self.assertEqual((destination / "tg_ai_bot_teloxide").read_text(),
                             "candidate" * 10000)

    def test_rollback_removes_artifacts_that_were_absent_before_install(self):
        missing = self.destinations[0] / "reconcile_comment_delivery"
        missing.unlink()
        result = self.invoke(self.stage("candidate"), "--backup")
        self.assertEqual(result.returncode, 0, result.stderr)
        backup = self.the_backup()
        restore = self.restore(backup)
        self.assertEqual(restore.returncode, 0, restore.stderr)
        self.assertFalse(missing.exists())
        self.assertEqual(
            (self.destinations[1] / "reconcile_comment_delivery").read_text(),
            "old",
        )

    def test_privacy_policy_update_is_idempotent_preserves_other_values_and_file_mode(self):
        environment_file = self.root / "opt" / "tg-ai-bot-teloxide" / ".env"
        environment_file.write_text(
            "TOKEN=synthetic-secret\n"
            "NEDOBOT_PRIVACY_MODE_POLICY=reconcile\n"
            "# NEDOBOT_PRIVACY_MODE_POLICY=strict\n"
            "NEDOBOT_PRIVACY_MODE_POLICY = strict\n"
        )
        environment_file.chmod(0o640)
        result = subprocess.run(["bash", str(PRIVACY_POLICY), str(environment_file)],
                                env=self.env, capture_output=True, check=False)
        self.assertEqual(result.returncode, 0, result.stderr)
        expected = (
            "TOKEN=synthetic-secret\n"
            "# NEDOBOT_PRIVACY_MODE_POLICY=strict\n"
            "NEDOBOT_PRIVACY_MODE_POLICY=observe\n"
        )
        self.assertEqual(environment_file.read_text(), expected)
        self.assertEqual(environment_file.stat().st_mode & 0o777, 0o640)
        result = subprocess.run(["bash", str(PRIVACY_POLICY), str(environment_file)],
                                env=self.env, capture_output=True, check=False)
        self.assertEqual(result.returncode, 0, result.stderr)
        self.assertEqual(environment_file.read_text(), expected)
        self.assertNotIn(b"synthetic-secret", result.stdout + result.stderr)

    def test_startup_verify_mode_update_is_idempotent_preserves_other_values_and_file_mode(self):
        environment_file = self.root / "opt" / "tg-ai-bot-teloxide" / ".env"
        environment_file.write_text(
            "TOKEN=synthetic-secret\n"
            "ANATASE_STARTUP_MIGRATION_MODE=migrate\n"
            "# ANATASE_STARTUP_MIGRATION_MODE=verify\n"
            "ANATASE_STARTUP_MIGRATION_MODE = verify\n"
        )
        environment_file.chmod(0o640)
        result = subprocess.run(["bash", str(STARTUP_VERIFY_POLICY), str(environment_file)],
                                env=self.env, capture_output=True, check=False)
        self.assertEqual(result.returncode, 0, result.stderr)
        expected = (
            "TOKEN=synthetic-secret\n"
            "# ANATASE_STARTUP_MIGRATION_MODE=verify\n"
            "ANATASE_STARTUP_MIGRATION_MODE=verify\n"
        )
        self.assertEqual(environment_file.read_text(), expected)
        self.assertEqual(environment_file.stat().st_mode & 0o777, 0o640)
        result = subprocess.run(["bash", str(STARTUP_VERIFY_POLICY), str(environment_file)],
                                env=self.env, capture_output=True, check=False)
        self.assertEqual(result.returncode, 0, result.stderr)
        self.assertEqual(environment_file.read_text(), expected)
        self.assertNotIn(b"synthetic-secret", result.stdout + result.stderr)

    def test_oci_profile_preserves_default_and_separates_native_candidate(self):
        package = SCRIPT.parents[1] / "deploy/anatase-podman/package.sh"
        shell = package.read_text().split("stage=$(mktemp -d)", 1)[0]
        shell += '\nprintf "%s %s\\n" "$profile" "$image_name"\n'
        commit = "b" * 40
        bundle = self.root / "profile-bundle"
        bundle.mkdir()
        for extra, expected in (
            ("", "postgres-default anatase"),
            ("build_profile=postgres-default\n", "postgres-default anatase"),
            ("build_profile=native-candidate\n", "native-candidate anatase-native-candidate"),
            ("build_profile=unknown\n", None),
            ("build_profile=native-candidate\nbuild_profile=postgres-default\n", None),
        ):
            with self.subTest(extra=extra):
                (bundle / "BUILD_INFO.txt").write_text(f"rustc synthetic\n{commit}\n{extra}")
                result = subprocess.run(["bash", "-c", shell, str(package), str(bundle),
                                         str(self.root / "unused-output"), commit],
                                        text=True, capture_output=True, check=False)
                if expected is None:
                    self.assertNotEqual(result.returncode, 0, result.stderr)
                else:
                    self.assertEqual(result.returncode, 0, result.stderr)
                    self.assertEqual(result.stdout.strip(), expected)
                self.assertFalse((self.root / "unused-output").exists())

    def test_native_candidate_bundle_is_build_only_and_separately_named(self):
        workflow = WORKFLOW.read_text()
        self.assertIn("if: ${{ inputs.deploy && !inputs.native_candidate }}", workflow)
        self.assertIn("required+=(rules-opt-in)", workflow)
        step = workflow.split("        id: source\n", 1)[1].split("      - name: Require successful required CI", 1)[0]
        shell = textwrap.dedent(step.split("        run: |\n", 1)[1])
        for native, package, deploy, expected in (
            (False, False, False, "postgres-default"),
            (True, False, False, "native-candidate"),
            (True, True, False, "native-candidate"),
            (True, False, True, None),
            (True, True, True, None),
            (False, True, True, None),
        ):
            with self.subTest(native=native, package=package, deploy=deploy):
                output = self.root / "workflow-output"
                output.write_text("")
                env = {"PATH": os.environ["PATH"], "GITHUB_OUTPUT": str(output),
                       "DEPLOY_REQUESTED": str(deploy).lower(),
                       "PACKAGE_OCI_REQUESTED": str(package).lower(),
                       "NATIVE_CANDIDATE_REQUESTED": str(native).lower(),
                       "SOURCE_REF": "HEAD"}
                result = subprocess.run(["bash", "-euo", "pipefail"], input=shell,
                                        text=True, capture_output=True, env=env,
                                        cwd=SCRIPT.parents[1], check=False)
                if expected is None:
                    self.assertNotEqual(result.returncode, 0, result.stderr)
                    self.assertEqual(output.read_text(), "")
                else:
                    self.assertEqual(result.returncode, 0, result.stderr)
                    values = dict(line.split("=", 1) for line in output.read_text().splitlines())
                    self.assertEqual(values["profile"], expected)
                    self.assertEqual(values["bundle_prefix"], "anatase-native-candidate" if native else "nedobot-release")
                    self.assertEqual(values["oci_prefix"], "anatase-native-candidate-oci" if native else "anatase-oci")

    def test_native_migration_tool_artifact_is_separate_and_abi_checked(self):
        workflow = WORKFLOW.read_text()
        guard = "if: ${{ inputs.native_candidate && !inputs.deploy }}"
        build = workflow.split("      - name: Build native migration utility (artifact only)\n", 1)[1].split("      - name: Collect artifacts", 1)[0]
        self.assertIn(guard, build)
        self.assertIn("--locked --release --manifest-path tools/turso-migration/Cargo.toml", build)
        upload = workflow.split("        with:\n          name: anatase-native-migration-", 1)[0].rsplit("      - uses: actions/upload-artifact@v4\n", 1)[1]
        self.assertIn(guard, upload)
        self.assertIn("path: migration-dist/", workflow)
        self.assertNotIn("anatase-turso-migration", BINARIES)
        step = workflow.split("      - name: Collect artifacts\n", 1)[1].split("      - uses: actions/upload-artifact@v4", 1)[0]
        shell = textwrap.dedent(step.split("        run: |\n", 1)[1])
        # Test orchestration with synthetic files and deterministic tool stubs;
        # GitHub's release job checks the real executable's ABI on Ubuntu.
        for profile, tool, glibc, openssl, expected in (
            ("postgres-default", False, "2.39", False, True),
            ("native-candidate", True, "2.39", False, True),
            ("native-candidate", False, "2.39", False, False),
            ("native-candidate", True, "2.40", False, False),
            ("native-candidate", True, "2.39", True, False),
        ):
            with self.subTest(profile=profile, tool=tool, glibc=glibc, openssl=openssl):
                with tempfile.TemporaryDirectory(dir=self.root) as tmp:
                    root = Path(tmp)
                    release = root / "target/release"
                    release.mkdir(parents=True)
                    for binary in (*BINARIES, *(("anatase-turso-migration",) if tool else ())):
                        path = release / binary
                        path.write_text(f"synthetic executable {binary}\n")
                        path.chmod(0o755)
                    (root / "scripts").symlink_to(SCRIPT.parent, target_is_directory=True)
                    (root / "Cargo.lock").write_text("app-lock\n")
                    tool_lock = root / "tools/turso-migration/Cargo.lock"
                    tool_lock.parent.mkdir(parents=True)
                    tool_lock.write_text("tool-lock\n")
                    commands = root / "mock-bin"
                    commands.mkdir()
                    stubs = {
                        "git": "printf '%s\\n' " + "b" * 40,
                        "rustc": "printf '%s\\n' 'rustc synthetic'",
                        "objdump": 'if [[ "$2" == */anatase-turso-migration ]]; then printf "GLIBC_%s\\n" "$TOOL_GLIBC"; else echo GLIBC_2.39; fi',
                        "readelf": 'if [[ "$2" == */anatase-turso-migration && "$TOOL_OPENSSL" == true ]]; then echo "NEEDED [libssl.so.3]"; fi',
                    }
                    for name, body in stubs.items():
                        path = commands / name
                        path.write_text("#!/usr/bin/env bash\n" + body + "\n")
                        path.chmod(0o755)
                    env = {"PATH": f"{commands}:{os.environ['PATH']}", "BUILD_PROFILE": profile,
                           "TOOL_GLIBC": glibc, "TOOL_OPENSSL": str(openssl).lower()}
                    result = subprocess.run(["bash", "-euo", "pipefail"], input=shell,
                                            text=True, capture_output=True, env=env, cwd=root)
                    if not expected:
                        self.assertNotEqual(result.returncode, 0, result.stderr)
                        self.assertFalse((root / "migration-dist/SHA256SUMS").exists())
                        continue
                    self.assertEqual(result.returncode, 0, result.stderr)
                    self.assertFalse((root / "dist/anatase-turso-migration").exists())
                    migration = root / "migration-dist"
                    if profile == "postgres-default":
                        self.assertFalse(migration.exists())
                        continue
                    self.assertEqual({p.name for p in migration.iterdir()},
                                     {"anatase-turso-migration", "BUILD_INFO.txt", "SHA256SUMS"})
                    subprocess.run(["sha256sum", "--strict", "-c", "SHA256SUMS"], cwd=migration, check=True)
                    self.assertIn("migration_tool_cargo_lock_sha256=", (migration / "BUILD_INFO.txt").read_text())

    def test_release_workflow_shell_syntax_and_sequential_restart_rollback_gates(self):
        workflow = WORKFLOW.read_text()
        self.assertIn(
            "dist/set_privacy_mode_observe.sh \"$VPS_USER@$VPS_HOST:$stage/dist/\"",
            workflow,
        )
        # Release startup is verify-only and the bundle must not
        # change ACL: the deploy script prechecks the operator GRANT
        # read-only instead of issuing it.
        self.assertIn("set_startup_verify_mode.sh", workflow)
        self.assertIn("has_column_privilege", workflow)
        self.assertNotIn("-c 'GRANT SELECT", workflow)
        start = workflow.index("<<'REMOTE'\n") + len("<<'REMOTE'\n")
        end = workflow.index("\n          REMOTE\n", start)
        remote = textwrap.dedent(workflow[start:end])
        syntax = subprocess.run(["bash", "-n"], input=remote, text=True,
                                capture_output=True, check=False)
        self.assertEqual(syntax.returncode, 0, syntax.stderr)
        for required in (
            "trap rollback_on_failure EXIT",
            'install_release_binaries.sh" --restore "$backup_dir"',
            'bash "$stage_dir/dist/set_privacy_mode_observe.sh"',
            "assert_database_at_expected_migration tg_ai_bot",
            "assert_database_at_expected_migration tg_ai_bot_pvo",
            '[ "$migration_state" != "$expected_migration_version:false" ]',
            'journalctl --quiet -u "$unit"',
            "assert_privacy_policy tg-ai-bot-teloxide",
            "assert_privacy_policy nedobot-pvo",
            "deployment_complete=true",
        ):
            self.assertIn(required, remote)
        self.assertNotIn(
            "systemctl restart tg-ai-bot-teloxide nedobot-pvo",
            remote,
        )
        rollout = remote.index("# Keep the two polling services on separate restart/health steps.")
        gate_order = [
            remote.index("systemctl restart tg-ai-bot-teloxide", rollout),
            remote.index("wait_for_database tg_ai_bot tg-ai-bot-teloxide", rollout),
            remote.index("systemctl restart nedobot-pvo", rollout),
            remote.index("wait_for_database tg_ai_bot_pvo nedobot-pvo", rollout),
        ]
        self.assertEqual(gate_order, sorted(gate_order))
        self.assertLess(
            remote.index("assert_database_at_expected_migration tg_ai_bot"),
            remote.index('install_output="$(bash "$stage_dir/dist/install_release_binaries.sh"'),
        )
        self.assertLess(
            remote.index("assert_database_at_expected_migration tg_ai_bot_pvo"),
            remote.index("# Keep the two polling services on separate restart/health steps."),
        )
        # Verify contract is mirrored in preflight (staged migrate
        # --check) and the operator GRANT is prechecked before any
        # restart; verify-mode is set after install, before restarts.
        install_at = remote.index(
            'install_output="$(bash "$stage_dir/dist/install_release_binaries.sh"')
        self.assertLess(remote.index('"$stage_dir/dist/migrate" --check'), install_at)
        self.assertLess(remote.index("has_column_privilege"), install_at)
        self.assertLess(
            install_at,
            remote.index('bash "$stage_dir/dist/set_startup_verify_mode.sh"'),
        )
        self.assertLess(
            remote.index('bash "$stage_dir/dist/set_startup_verify_mode.sh"'),
            rollout,
        )

    def test_missing_binary_changes_neither_instance(self):
        stage = self.stage("incomplete")
        (stage / BINARIES[-1]).unlink()
        self.assertNotEqual(self.invoke(stage).returncode, 0)
        for destination in self.destinations:
            for binary in BINARIES:
                self.assertEqual((destination / binary).read_text(), "old")

    def test_journal_records_phases_and_restore_preserves_operator_edits(self):
        result = self.invoke(self.stage("candidate"), "--backup")
        self.assertEqual(result.returncode, 0, result.stderr)
        backup = self.the_backup()
        journal = self.root / "backups" / "journal.log"
        text = journal.read_text()
        for phase in ("install_started", "backup_verified", "layout_converted",
                      "generation_built", "generation_switched",
                      "installed_complete", "install_exit status=0"):
            self.assertIn(phase, text)
        # Operator edits the live .env and a TOML profile after backup;
        # rollback must restore the backup contents live while keeping
        # the edited versions as .pre-rollback.* siblings.
        env_file = self.root / "opt" / "tg-ai-bot-teloxide" / ".env"
        env_file.write_text("operator edited after backup\n")
        profile = self.root / "etc" / "llm_profiles.toml"
        profile.write_text("operator profile edit\n")
        restored = self.restore(backup)
        self.assertEqual(restored.returncode, 0, restored.stderr)
        self.assertEqual(env_file.read_text(), "synthetic tg-ai-bot-teloxide")
        preserved = list(env_file.parent.glob(".env.pre-rollback.*"))
        self.assertEqual(len(preserved), 1)
        self.assertEqual(preserved[0].read_text(), "operator edited after backup\n")
        self.assertEqual(profile.read_text(), "synthetic llm_profiles.toml")
        preserved_profiles = list(profile.parent.glob("llm_profiles.toml.pre-rollback.*"))
        self.assertEqual(len(preserved_profiles), 1)
        self.assertEqual(preserved_profiles[0].read_text(), "operator profile edit\n")
        self.assertIn("rollback_complete", journal.read_text())

    def test_copy_failure_changes_neither_instance_and_journals_it(self):
        # Simulated ENOSPC: every cp fails. Backup copies use cp for
        # .env, so the install must abort before any swap, remove the
        # partial backup, and leave the journal as durable evidence.
        stub = self.root / "stubbin"
        stub.mkdir()
        failing_cp = stub / "cp"
        failing_cp.write_text("#!/bin/sh\necho 'No space left on device' >&2\nexit 28\n")
        failing_cp.chmod(0o755)
        env = {**self.env, "PATH": f"{stub}:{os.environ['PATH']}"}
        result = subprocess.run(["bash", str(SCRIPT), str(self.stage("candidate")), "--backup"],
                                env=env, capture_output=True, check=False)
        self.assertNotEqual(result.returncode, 0)
        self.assertEqual(self.backups(), [])
        for destination in self.destinations:
            self.assertEqual((destination / "tg_ai_bot_teloxide").read_text(), "old")
            self.assertFalse(list(destination.glob(".release.*")))
        journal = (self.root / "backups" / "journal.log").read_text()
        self.assertIn("install_started", journal)
        self.assertIn("partial_backup_removed", journal)

    def test_sigterm_during_staging_changes_neither_instance(self):
        # ln stub counts only hardlink copies whose source is in the
        # stage dir (generation staging, after layout conversion and
        # backup) and sleeps on the 8th, giving a deterministic window
        # to SIGTERM the installer before any generation flip happens.
        import signal
        import time
        stub = self.root / "stubbin"
        stub.mkdir()
        real_ln = os.path.realpath(os.environ.get("LN_PATH", "/usr/bin/ln"))
        stage = self.stage("candidate")
        counter = self.root / "ln-count"
        slow_ln = stub / "ln"
        slow_ln.write_text(textwrap.dedent(f"""\
            #!/bin/sh
            case " $* " in
              *" {stage}/"*)
                count=$(cat {counter} 2>/dev/null || echo 0)
                count=$((count + 1))
                printf %s "$count" > {counter}
                if [ "$count" -eq 8 ]; then sleep 10; fi
                ;;
            esac
            exec {real_ln} "$@"
            """))
        slow_ln.chmod(0o755)
        env = {**self.env, "PATH": f"{stub}:{os.environ['PATH']}"}
        process = subprocess.Popen(
            ["bash", str(SCRIPT), str(stage), "--backup"],
            env=env, stdout=subprocess.PIPE, stderr=subprocess.PIPE)
        deadline = time.time() + 30
        while time.time() < deadline:
            if counter.exists() and counter.read_text().strip() == "8":
                break
            if process.poll() is not None:
                break
            time.sleep(0.05)
        self.assertEqual(counter.read_text().strip(), "8")
        process.send_signal(signal.SIGTERM)
        _, stderr = process.communicate(timeout=30)
        self.assertEqual(process.returncode, 143, stderr.decode())
        for destination in self.destinations:
            # Conversion already happened (staging is post-conversion):
            # dest is the legacy generation symlink, still serving old.
            self.assertTrue(destination.is_symlink())
            self.assertTrue(os.readlink(destination).startswith("generations/legacy-"))
            for binary in BINARIES:
                self.assertEqual((destination / binary).read_text(), "old")
            self.assertFalse(list(destination.glob(".release.*")))
        journal = (self.root / "backups" / "journal.log").read_text()
        self.assertIn("install_started", journal)
        self.assertIn("install_exit status=143", journal)
        self.assertNotIn("generation_switched", journal)
        # The verified backup survives a staging-phase TERM, so a
        # later rollback remains possible.
        self.assertEqual(len(self.backups()), 1)

    def test_generation_layout_switches_atomically_and_retains_previous(self):
        result = self.invoke(self.stage("candidate"), "--backup")
        self.assertEqual(result.returncode, 0, result.stderr)
        for destination in self.destinations:
            self.assertTrue(destination.is_symlink())
            target = (destination.parent / "generations" / destination.resolve().name)
            self.assertTrue(target.is_dir())
            self.assertEqual((destination / "tg_ai_bot_teloxide").read_text(),
                             "candidate" * 10000)
        result = self.invoke(self.stage("candidate2"))
        self.assertEqual(result.returncode, 0, result.stderr)
        for destination in self.destinations:
            # Second flip: new generation live, previous retained.
            self.assertEqual((destination / "tg_ai_bot_teloxide").read_text(),
                             "candidate2" * 10000)
            generations = sorted((destination.parent / "generations").iterdir())
            self.assertGreaterEqual(len(generations), 2)

    def test_failed_switch_leaves_previous_generation_live(self):
        # mv stub fails only the symlink flip (.release-link), after
        # staging succeeded: the visible generation must stay the old
        # one (no mixed set), and no generation_switched is journaled.
        result = self.invoke(self.stage("candidate"), "--backup")
        self.assertEqual(result.returncode, 0, result.stderr)
        live_before = {d: os.readlink(d) for d in self.destinations}
        stub = self.root / "stubbin"
        stub.mkdir()
        real_mv = os.path.realpath("/usr/bin/mv")
        failing_mv = stub / "mv"
        failing_mv.write_text(textwrap.dedent(f"""\
            #!/bin/sh
            case " $* " in
              *".release-link"*) echo "mv: simulated switch failure" >&2; exit 1 ;;
            esac
            exec {real_mv} "$@"
            """))
        failing_mv.chmod(0o755)
        env = {**self.env, "PATH": f"{stub}:{os.environ['PATH']}"}
        result = subprocess.run(["bash", str(SCRIPT), str(self.stage("candidate2")), "--backup"],
                                env=env, capture_output=True, check=False)
        self.assertNotEqual(result.returncode, 0)
        for destination in self.destinations:
            self.assertTrue(destination.is_symlink())
            # Symlink target unchanged: the failed flip never went live.
            self.assertEqual(os.readlink(destination), live_before[destination])
            self.assertEqual((destination / "tg_ai_bot_teloxide").read_text(),
                             "candidate" * 10000)
            self.assertFalse(list(destination.parent.glob(".release-link.*")))
        journal = (self.root / "backups" / "journal.log").read_text()
        # The second install journaled the switch failure and contains
        # no generation_switched lines beyond the first install's two.
        self.assertIn("generation_switch_failed", journal)
        self.assertEqual(journal.count("generation_switched"), 2)

    def test_generation_preserves_extras_and_prunes_old_generations(self):
        for destination in self.destinations:
            (destination / "operator-extra.txt").write_text("keep me")
            subdir = destination / "notes"
            subdir.mkdir(exist_ok=True)
            (subdir / "note.txt").write_text("keep me too")
        for name in ("candidate", "candidate2", "candidate3", "candidate4", "candidate5"):
            result = self.invoke(self.stage(name))
            self.assertEqual(result.returncode, 0, result.stderr)
        for destination in self.destinations:
            self.assertEqual((destination / "operator-extra.txt").read_text(), "keep me")
            self.assertEqual((destination / "notes" / "note.txt").read_text(), "keep me too")
            generations = list((destination.parent / "generations").iterdir())
            # Live + newest two others retained; older pruned.
            self.assertEqual(len(generations), 3)

    def test_concurrent_installs_keep_one_complete_release_in_both_instances(self):
        stages = [self.stage("alpha"), self.stage("beta")]
        processes = [subprocess.Popen(["bash", str(SCRIPT), str(stage)], env=self.env,
                                      stdout=subprocess.PIPE, stderr=subprocess.PIPE)
                     for stage in stages]
        for process in processes:
            process.communicate(timeout=20)
            self.assertEqual(process.returncode, 0)
        contents = [(destination / binary).read_text()
                    for destination in self.destinations for binary in BINARIES]
        self.assertEqual(len(set(contents)), 1)
        self.assertIn(contents[0], ["alpha" * 10000, "beta" * 10000])
        for destination in self.destinations:
            self.assertFalse(list(destination.glob(".release.*")))


if __name__ == "__main__":
    unittest.main()
