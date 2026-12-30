# SPDX-License-Identifier: Apache-2.0
"""A Bot's file judged off KAS on what it adds to the worker base.

The worker base reaches every worker without the Bot's file, so a hook the file
repeats from the base, on an event the backend fires, is no policy of the file's
own: a backend that applies no spec policy must not refuse the worker for it. A
repeated entry the backend does not run (a ``preToolUse`` check on claude, a
permission rule, a tool setting) and anything the file adds beyond the base still
refuse.
"""

from __future__ import annotations

import json

import pytest

from kiro_crew import mate_worker, mate_worker_kit
from kiro_crew.agent_sdk.backends import ACP_BACKEND_PI
from kiro_crew.config import paths
from kiro_crew.mate_spec_policy import SpecPolicyUncarried

BASE_HOOK = {"matcher": "execute_bash", "command": "crew-audit.sh"}
BASE_CHECK = {"matcher": "execute_bash", "command": "crew-check.sh"}
OWN_HOOK = {"matcher": "execute_bash", "command": "bot-audit.sh"}
BASE_RULE = {"capability": "web_fetch", "effect": "allow"}
DENY = {"capability": "filesystem", "match": ["/etc/**"], "effect": "deny"}
BASE_SETTING = {"allowedPaths": ["~/notes"]}

WORKER_BASE = {
    "name": "kirocrew-mate-worker",
    "prompt": "base",
    "tools": ["*"],
    "allowedTools": ["fs_read"],
    "mcpServers": {},
    "hooks": {"postToolUse": [BASE_HOOK], "preToolUse": [BASE_CHECK]},
    "permissions": {"rules": [BASE_RULE]},
    "toolsSettings": {"fs_write": BASE_SETTING},
}


@pytest.fixture(autouse=True)
def _no_ceiling(_floor_monkeypatch):
    from kiro_crew.platform import governance

    _floor_monkeypatch.setattr(
        governance, "sanitize_agent_config_governance", lambda spec, **_k: None
    )


def _bot_file(monkeypatch, tmp_path, policy: dict) -> None:
    spec = {"name": "pixel", "prompt": "Bot.", "tools": ["*"], "mcpServers": {}, **policy}
    (tmp_path / "pixel.json").write_text(json.dumps(spec), encoding="utf-8")
    monkeypatch.setattr(paths, "mate_agents_dir", lambda: tmp_path)
    monkeypatch.setattr(mate_worker, "mate_file_for_member", lambda member_id, config=None: "pixel")
    monkeypatch.setattr(mate_worker_kit, "_worker_base_or_none", lambda: dict(WORKER_BASE))


def _resolve() -> dict:
    return mate_worker.resolve_worker_spec(
        dict(WORKER_BASE), "m-1", refuse_spec_policy=True, spec_policy_backend="claude"
    )


def test_an_observer_hook_the_base_already_holds_does_not_refuse_the_worker(monkeypatch, tmp_path):
    _bot_file(monkeypatch, tmp_path, {"hooks": {"postToolUse": [BASE_HOOK]}})
    merged = _resolve()
    assert merged["hooks"]["postToolUse"] == [BASE_HOOK]
    assert mate_worker.kas_only_worker_fields("m-1", "claude") == ()


def test_a_hook_the_base_does_not_hold_still_refuses(monkeypatch, tmp_path):
    _bot_file(monkeypatch, tmp_path, {"hooks": {"postToolUse": [BASE_HOOK, OWN_HOOK]}})
    with pytest.raises(SpecPolicyUncarried) as caught:
        _resolve()
    assert caught.value.fields == ["hooks"]
    assert mate_worker.kas_only_worker_fields("m-1", "claude") == ("hooks",)


def test_a_base_held_check_claude_never_fires_still_refuses(monkeypatch, tmp_path):
    _bot_file(monkeypatch, tmp_path, {"hooks": {"preToolUse": [BASE_CHECK]}})
    with pytest.raises(SpecPolicyUncarried) as caught:
        _resolve()
    assert caught.value.fields == ["hooks"]
    assert mate_worker.kas_only_worker_fields("m-1", "claude") == ("hooks",)


def test_a_base_held_rule_still_refuses_off_kas(monkeypatch, tmp_path):
    _bot_file(monkeypatch, tmp_path, {"permissions": {"rules": [BASE_RULE]}})
    with pytest.raises(SpecPolicyUncarried) as caught:
        _resolve()
    assert caught.value.fields == ["permissions"]
    assert mate_worker.kas_only_worker_fields("m-1", "claude") == ("permissions",)


def test_a_deny_rule_beside_a_base_held_rule_still_refuses(monkeypatch, tmp_path):
    _bot_file(monkeypatch, tmp_path, {"permissions": {"rules": [BASE_RULE, DENY]}})
    with pytest.raises(SpecPolicyUncarried) as caught:
        _resolve()
    assert caught.value.fields == ["permissions"]
    assert mate_worker.kas_only_worker_fields("m-1", "claude") == ("permissions",)


def test_a_base_held_tool_setting_still_shows_for_the_harness(monkeypatch, tmp_path):
    _bot_file(monkeypatch, tmp_path, {"toolsSettings": {"fs_write": BASE_SETTING}})
    assert mate_worker.kas_only_worker_fields("m-1", "claude") == ("toolsSettings",)


def test_kas_judges_every_base_held_entry_as_held(monkeypatch, tmp_path):
    _bot_file(
        monkeypatch,
        tmp_path,
        {
            "hooks": {"preToolUse": [BASE_CHECK]},
            "permissions": {"rules": [BASE_RULE]},
            "toolsSettings": {"fs_write": BASE_SETTING},
        },
    )
    from kiro_crew.mate_spec_policy import unheld_policy

    assert (
        unheld_policy(json.loads((tmp_path / "pixel.json").read_text()), WORKER_BASE, "kas") == {}
    )


def test_an_unread_base_judges_the_whole_file(monkeypatch, tmp_path):
    _bot_file(monkeypatch, tmp_path, {"hooks": {"postToolUse": [BASE_HOOK]}})
    monkeypatch.setattr(mate_worker_kit, "_worker_base_or_none", lambda: None)
    assert mate_worker.kas_only_worker_fields("m-1", "claude") == ("hooks",)


def _carry(monkeypatch, source: dict, base: dict = WORKER_BASE) -> dict:
    """``pixel``'s file after Add abilities carries *source*'s policy onto a claude worker."""
    monkeypatch.setattr(mate_worker_kit, "_worker_base_or_none", lambda: dict(base))
    monkeypatch.setattr(mate_worker_kit, "_crewmate_backend", lambda member, held: "claude")
    new_spec = {"name": "pixel", "prompt": "Bot.", "tools": ["*"], "mcpServers": {}}
    mate_worker_kit._carry_policy("pixel", new_spec, source)
    return new_spec


def test_add_abilities_takes_a_template_repeating_a_base_observer_hook(monkeypatch):
    assert "hooks" not in _carry(monkeypatch, {"hooks": {"postToolUse": [BASE_HOOK]}})


def test_add_abilities_refuses_a_template_repeating_a_check_claude_never_fires(monkeypatch):
    with pytest.raises(mate_worker_kit.WorkerKitError) as caught:
        _carry(monkeypatch, {"hooks": {"preToolUse": [BASE_CHECK]}})
    assert caught.value.code == "template_policy_backend_unsupported"
    assert caught.value.detail == "hooks"


SEEDED_TOOLS = ["web_fetch", "@kirocrew-core"]


def _seeded(monkeypatch, spec: dict) -> dict:
    """*spec* with the ``permissions`` block Crew seeds from its ``allowedTools``."""
    from kiro_crew.agent_materialization import auto_approve

    monkeypatch.setattr(auto_approve, "_spec_permissions_accepted", lambda: True)
    seeded = {**spec, "allowedTools": list(SEEDED_TOOLS)}
    seeded.pop("permissions", None)
    auto_approve._seed_kas_permissions(seeded)
    assert seeded["permissions"]["rules"]
    assert {r["effect"] for r in seeded["permissions"]["rules"]} == {"allow"}
    return seeded


def test_add_abilities_leaves_out_seeded_allow_rules_the_base_holds_on_claude(monkeypatch):
    base = _seeded(monkeypatch, WORKER_BASE)
    template = _seeded(monkeypatch, {"name": "helper", "prompt": "Help."})
    assert "permissions" not in _carry(monkeypatch, template, base)


def test_add_abilities_keeps_a_settings_harness_bot_on_claude_for_seeded_allow_rules(
    monkeypatch, tmp_path
):
    """The real backend read: a template repeating the base's seeded allow rules
    writes no policy, so the Bot that follows the Settings harness stays on claude."""
    from types import SimpleNamespace

    from kiro_crew.config import loader_builders
    from kiro_crew.config.loader import KiroCrewAgentConfig
    from kiro_crew.crewmate_harness import worker_backend_for_spec

    base = _seeded(monkeypatch, WORKER_BASE)
    template = _seeded(monkeypatch, {"name": "helper", "prompt": "Help."})
    agent = SimpleNamespace(acp_backend="claude", member_acp_backend="claude", kas_bundle=False)
    loader_builders.mark_member_backend_inherited(agent, True)
    cfg = SimpleNamespace(
        agent=agent, agents={"pixel": KiroCrewAgentConfig(member_id="pixel", kiro_agent="pixel")}
    )
    monkeypatch.setattr("kiro_crew.config.loader.KiroCrewConfig.load", staticmethod(lambda: cfg))
    monkeypatch.setattr(mate_worker_kit, "_worker_base_or_none", lambda: dict(base))
    new_spec = {"name": "pixel", "prompt": "Bot.", "tools": ["*"], "mcpServers": {}}
    mate_worker_kit._carry_policy("pixel", new_spec, template)
    assert "permissions" not in new_spec
    _bot_file(monkeypatch, tmp_path, {})
    monkeypatch.setattr(mate_worker_kit, "_worker_base_or_none", lambda: dict(base))
    kas_fields = mate_worker.kas_only_worker_fields("pixel", "claude")
    assert kas_fields == ()
    assert worker_backend_for_spec(cfg, "pixel", bool(kas_fields)) == "claude"


@pytest.mark.parametrize("effect", ["deny", "ask"])
def test_add_abilities_refuses_a_repeated_base_restricting_rule_on_claude(monkeypatch, effect):
    rule = {**DENY, "effect": effect}
    base = {**WORKER_BASE, "permissions": {"rules": [BASE_RULE, rule]}}
    with pytest.raises(mate_worker_kit.WorkerKitError) as caught:
        _carry(monkeypatch, {"permissions": {"rules": [BASE_RULE, rule]}}, base)
    assert caught.value.code == "template_policy_backend_unsupported"
    assert caught.value.detail == "permissions"


def test_add_abilities_resolves_no_backend_for_a_template_without_policy(monkeypatch):
    def unresolved(member, held):
        raise AssertionError("a template that carries no policy needs no backend")

    monkeypatch.setattr(mate_worker_kit, "_crewmate_backend", unresolved)
    new_spec = {"name": "pixel", "prompt": "Bot.", "tools": ["*"], "mcpServers": {}}
    mate_worker_kit._carry_policy("pixel", new_spec, {"tools": ["fs_read"]})


KEY = "dashboard:chat-9"


def _worker_session(monkeypatch, tmp_path, policy: dict) -> None:
    """``pixel``'s file beside the worker base on disk; its worker session is ``KEY``."""
    from types import SimpleNamespace

    from kiro_crew.acp import session_mcp

    _bot_file(monkeypatch, tmp_path, policy)
    (tmp_path / "kirocrew-mate-worker.json").write_text(json.dumps(WORKER_BASE), encoding="utf-8")
    monkeypatch.setattr(mate_worker, "globally_disabled_refs", lambda names: [])
    monkeypatch.setattr(session_mcp, "_global_settings", lambda: {})
    monkeypatch.setattr(
        "kiro_crew.execution_context.read_session_execution",
        lambda key, **_kw: SimpleNamespace(member_id="m-1") if key == KEY else None,
    )


def _claude_projection():
    from kiro_crew.acp_backends import ACP_BACKEND_CLAUDE
    from kiro_crew.providers.mirrors.registry import mirror_for

    return mirror_for(ACP_BACKEND_CLAUDE).session_projection(
        "kirocrew-mate-worker", permission_surface_owned=True, session_key=KEY
    )


def test_the_claude_worker_start_takes_a_base_held_observer_hook(monkeypatch, tmp_path):
    _worker_session(monkeypatch, tmp_path, {"hooks": {"postToolUse": [BASE_HOOK]}})
    assert _claude_projection() is not None


def test_the_claude_worker_start_refuses_a_base_held_check(monkeypatch, tmp_path):
    _worker_session(monkeypatch, tmp_path, {"hooks": {"preToolUse": [BASE_CHECK]}})
    with pytest.raises(SpecPolicyUncarried) as caught:
        _claude_projection()
    assert caught.value.fields == ["hooks"]


def test_add_abilities_moves_a_settings_harness_bot_on_claude_to_kas_for_a_base_check(
    monkeypatch, tmp_path
):
    """The real backend read: the save keeps a repeated ``preToolUse`` check claude never
    fires, so the Bot that follows the Settings harness runs on KAS, which applies it."""
    from types import SimpleNamespace

    from kiro_crew.acp_backends import ACP_BACKEND_KAS
    from kiro_crew.config import loader_builders
    from kiro_crew.config.loader import KiroCrewAgentConfig
    from kiro_crew.crewmate_harness import worker_backend_for_spec

    agent = SimpleNamespace(acp_backend="claude", member_acp_backend="claude", kas_bundle=False)
    loader_builders.mark_member_backend_inherited(agent, True)
    cfg = SimpleNamespace(
        agent=agent, agents={"pixel": KiroCrewAgentConfig(member_id="pixel", kiro_agent="pixel")}
    )
    monkeypatch.setattr("kiro_crew.config.loader.KiroCrewConfig.load", staticmethod(lambda: cfg))
    monkeypatch.setattr(mate_worker_kit, "_worker_base_or_none", lambda: dict(WORKER_BASE))
    new_spec = {"name": "pixel", "prompt": "Bot.", "tools": ["*"], "mcpServers": {}}
    mate_worker_kit._carry_policy("pixel", new_spec, {"hooks": {"preToolUse": [BASE_CHECK]}})
    assert new_spec["hooks"] == {"preToolUse": [BASE_CHECK]}
    _bot_file(monkeypatch, tmp_path, {"hooks": new_spec["hooks"]})
    kas_fields = mate_worker.kas_only_worker_fields("pixel", "claude")
    assert kas_fields == ("hooks",)
    assert worker_backend_for_spec(cfg, "pixel", bool(kas_fields)) == ACP_BACKEND_KAS


@pytest.mark.parametrize("backend", [ACP_BACKEND_PI, ""])
def test_a_backend_that_fires_no_spec_hook_sets_nothing_of_the_base_aside(backend):
    from kiro_crew.agent_sdk.capabilities import capabilities_for
    from kiro_crew.mate_spec_policy import policy_of, unheld_policy

    caps = capabilities_for(backend)
    assert not caps.crew_fires_spec_hooks and not caps.crew_fires_spec_observer_hooks
    assert unheld_policy(WORKER_BASE, WORKER_BASE, backend) == policy_of(WORKER_BASE)


def test_the_claude_worker_deny_rules_take_a_base_held_observer_hook(monkeypatch, tmp_path):
    from kiro_crew.acp.session_mcp_crewmate import crewmate_worker_deny_rules

    _worker_session(monkeypatch, tmp_path, {"hooks": {"postToolUse": [BASE_HOOK]}})
    rules = crewmate_worker_deny_rules(
        "kirocrew-mate-worker", work_dir=None, session_key=KEY, backend="claude"
    )
    assert rules == []
