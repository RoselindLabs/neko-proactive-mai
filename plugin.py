"""Neko Proactive Mai — 基于 Maisaka Planner 主动找话题。

不再自行构建 prompt 和调用 LLM，而是通过 maisaka.proactive.trigger()
将群聊冷场或私聊生活分享的独立意图注入 Planner 上下文，由 Maisaka 基于
人格、记忆、上下文和工具自行决定是否回复及如何表达。
"""

from __future__ import annotations

import asyncio
import random
import time
import json
from datetime import datetime, time as datetime_time
from typing import Dict, NamedTuple, Optional, Tuple

from maibot_sdk import API, Command, HookHandler, MaiBotPlugin, Tool
from maibot_sdk.types import ErrorPolicy, HookMode, HookOrder, ToolParameterInfo, ToolParamType

from .config import GROUP_PROACTIVE_INTENT, PRIVATE_PROACTIVE_INTENT, LonelyMaiConfig
from .prompt_visibility import filter_request, pending_offers, inject_offers
from .wake_store import (
    CONTRACT,
    PENDING,
    WAKE_LEASE_SECONDS,
    WakeStore,
    text,
    singles,
    all_singles,
    single_revision,
    selected_single,
    target_identity,
    target_keys,
    telegram_key,
    retain_wake_attempts,
)
from .webui import WakeManagement
from .time_input import DEFAULT_ZONE, simple_instant


# ==================== 工具函数 ====================


def parse_time(time_str: str) -> datetime_time:
    hour, minute = map(int, time_str.split(":"))
    return datetime_time(hour, minute)


def is_in_time_range(current: datetime_time, start: datetime_time, end: datetime_time) -> bool:
    if start <= end:
        return start <= current <= end
    else:  # 跨夜
        return current >= start or current <= end


# ==================== 聊天流状态 ====================


class ChatStreamState:
    def __init__(self, stream_id: str, target_id: str, *, is_group: bool = False):
        self.stream_id = stream_id
        self.target_id = target_id
        self.platform, self.account_id, self.user_id = target_identity(target_id)
        self.is_group = is_group
        self.last_proactive_time: float = 0.0


class RegularCheckDeadline(NamedTuple):
    cadence: Tuple[int, int]
    monotonic_at: float
    wall_at: Optional[float]


# ==================== 插件主类 ====================


class LonelyMaiPlugin(WakeManagement, MaiBotPlugin):
    config_model = LonelyMaiConfig

    def __init__(self):
        super().__init__()
        self._states: Dict[Tuple[bool, str], ChatStreamState] = {}
        self._scheduler_task: Optional[asyncio.Task] = None
        self._bot_qq: str = ""
        self._lifecycle_lock = asyncio.Lock()
        self._life = None
        self._wake_lock = asyncio.Lock()
        self._wake_event = asyncio.Event()
        self._wakes = None
        self._wake_ready = False
        self._regular_deadlines: Dict[bool, RegularCheckDeadline] = {}
        self._next_pass_at = None
        self._scheduler_phase = "stopped"
        self._observations = {}
        self._submission_results = {}
        self._management_operation = "尚无管理操作"
        self._management_epoch = 0
        self._wake_inflight = None

    # ========== 生命周期 ==========

    async def on_load(self) -> None:
        self._get_wakes().recover(time.time())
        # Runner may reactivate this same unloaded instance on a failed reload.
        # Its closed bridges have drained; reopen lazily from the durable ledger.
        self._life = None
        self._bilibili = None
        self._wake_ready = True
        await self._sync_scheduler()

    async def on_unload(self) -> None:
        from .life_bridge import finish_owned

        self._management_epoch = getattr(self, "_management_epoch", 0) + 1
        self._wake_ready = False

        async def cleanup():
            async with self._lifecycle_lock:
                await self._stop_scheduler()
                for bridge in (self._life, getattr(self, "_bilibili", None)):
                    if bridge is not None:
                        await bridge.close()

        await finish_owned(cleanup())
        self.ctx.logger.info("Neko Proactive Mai 已卸载")

    async def on_config_update(self, *args, **kwargs):
        del args, kwargs
        self._management_epoch = getattr(self, "_management_epoch", 0) + 1
        await self._sync_scheduler()

    async def _stop_scheduler(self, *, keep_regular: bool = False) -> None:
        task = self._scheduler_task
        self._scheduler_task = None
        if task is not None:
            task.cancel()
            await asyncio.gather(task, return_exceptions=True)
        if not keep_regular:
            self._regular_deadlines = {}
        self._next_pass_at = None
        self._scheduler_phase = "stopped"

    async def _sync_scheduler(self) -> None:
        async with self._lifecycle_lock:
            await self._stop_scheduler(keep_regular=True)
            # Management stays readable when automatic scheduling is disabled.
            self._bot_qq = await self._get_global_str("bot.qq_account", "")
            if not self.config.plugin.enabled or not self.config.scheduler.enabled:
                self._regular_deadlines = {}
                self.ctx.logger.info("Neko Proactive Mai 调度器已禁用")
                return
            # Keep cooldown state; only the scheduler resolves targets, avoiding
            # concurrent replacement of states during an in-flight trigger.
            self._scheduler_task = asyncio.create_task(self._schedule_loop())
            self._scheduler_phase = "starting"
            self.ctx.logger.info("Neko Proactive Mai 调度器已启动")

    async def _get_global_str(self, key: str, default: str = "") -> str:
        try:
            val = await self.ctx.config.get(key, default)
        except Exception as e:
            self.ctx.logger.warning(f"读取全局配置 {key} 失败: {e}")
            return default
        if isinstance(val, dict):
            val = val.get("value", default)
        return str(val or default)

    async def _init_target_streams(self) -> None:
        previous = {key: state.last_proactive_time for key, state in self._states.items()}
        resolved: Dict[Tuple[bool, str], ChatStreamState] = {}

        for group_qq in self.config.target.allowed_groups:
            target_id = str(group_qq).strip()
            if not target_id:
                continue
            sid = await self._resolve_session_id(target_id, True)
            if sid:
                key = (True, target_id)
                state = ChatStreamState(sid, target_id, is_group=True)
                state.last_proactive_time = previous.get(key, 0.0)
                resolved[key] = state
            else:
                if (True, target_id) in self._states:
                    state = ChatStreamState("", target_id, is_group=True)
                    state.last_proactive_time = previous[(True, target_id)]
                    resolved[(True, target_id)] = state
                self.ctx.logger.warning(f"无法解析群聊: {target_id}")

        for user_qq in self.config.target.allowed_friends:
            target_id = str(user_qq).strip()
            if not target_id:
                continue
            sid = await self._resolve_session_id(target_id, False)
            if sid:
                key = (False, target_id)
                state = ChatStreamState(sid, target_id, is_group=False)
                state.last_proactive_time = previous.get(key, 0.0)
                resolved[key] = state
            else:
                if (False, target_id) in self._states:
                    state = ChatStreamState("", target_id)
                    state.last_proactive_time = previous[(False, target_id)]
                    resolved[(False, target_id)] = state
                self.ctx.logger.warning(f"无法解析私聊: {target_id}")

        for target_id in self._telegram_targets():
            sid = await self._resolve_session_id(target_id, False)
            key = (False, target_id)
            # Plan-only states are in the original map, never the base cycle.
            state = ChatStreamState(sid or "", target_id)
            state.last_proactive_time = previous.get(key, 0.0)
            resolved[key] = state

        changed = set(resolved) != set(self._states)
        self._states = resolved
        if changed or not resolved:
            self.ctx.logger.info(f"共注册 {len(self._states)} 个目标流")

    async def _resolve_session_id(self, qq: str, is_group: bool) -> Optional[str]:
        try:
            # One strict parser for scheduling, tools and management. Missing or
            # untrusted identity is unavailable, never authority to use a cached ID.
            stream = await self._management_stream(qq, is_group)
        except Exception as e:
            self.ctx.logger.error(f"ctx.chat 查询失败 ({qq}): {e}")
            return None
        return stream["session"] if stream else None

    # ========== 调度循环 ==========

    def _get_wakes(self):
        if self._wakes is None:
            self._wakes = WakeStore(self.ctx.paths.data_dir)
        return self._wakes

    def _automatic_enabled(self):
        return self.config.plugin.enabled and self.config.scheduler.enabled

    def _guard_until(self, row):
        return max(row["attempted"], row.get("guard", 0)) + 60

    def _target_guard(self, data, target):
        rows = [
            *singles(data, target),
            data.get("repeats", {}).get(target),
            data.get("dayplans", {}).get(target),
        ]
        return max((self._guard_until(row) for row in rows if row), default=0)

    @Tool(
        "neko_proactive_wake",
        description="在当前授权私聊预约一次唤醒。",
        parameters=[
            ToolParameterInfo(
                name="action",
                description="get查看；add新增，不覆盖其他预约；update修改未到点且未提交的预约；cancel取消待处理的预约",
                enum_values=["get", "add", "update", "cancel"],
            ),
            ToolParameterInfo(
                name="at",
                description="北京时间，未来1分钟至7天。可填10分钟后、21:30、明天09:00或日期时间；只填时分指今天。add必填，update省略保留",
                required=False,
            ),
            ToolParameterInfo(
                name="intent",
                description="1～240字的话题或依据。add必填，update省略保留",
                required=False,
            ),
            ToolParameterInfo(
                name="item_id",
                description="get返回的完整预约ID；update/cancel必填，add不填",
                required=False,
            ),
            ToolParameterInfo(
                name="version",
                description="get返回的该条预约版本；update/cancel必填，add不填",
                required=False,
            ),
        ],
        platforms=["qq", "telegram"],
        chat_scope="private",
        trusted_context=CONTRACT,
    )
    async def private_wake(
        self, action="get", at="", timezone="", intent="", item_id="", version="", **kwargs
    ):
        from .webui import tool_result

        try:
            async with self._wake_lock:
                if not self._wake_ready or not self._automatic_enabled():
                    raise ValueError("wake_disabled")
                identity = await self._repeat_identity(kwargs)
                if not identity:
                    raise ValueError("trusted_private_context_required")
                target, session = identity
                row = self._change_wake_locked(
                    action,
                    target,
                    session,
                    at,
                    timezone,
                    intent,
                    simple=not timezone,
                    item_id=item_id,
                    version=version,
                )
                from .dayplan import item_version

                rows = sorted(
                    (
                        r
                        for r in singles(self._get_wakes().read(), target)
                        if r["session"] == session
                    ),
                    key=lambda r: r["due"],
                )
                view = [{**r, "item_id": r["id"], "version": item_version(r)} for r in rows]
                return tool_result(
                    "wake",
                    {
                        "success": True,
                        "wake": row,
                        "items": view,
                        "message": {
                            "get": "单次预约",
                            "set": "单次预约已保存",
                            "add": "单次预约已保存",
                            "update": "单次预约已修改",
                            "cancel": "单次预约已取消",
                        }[action],
                        "next_at": next((r["at"] for r in rows if r["status"] in PENDING), None),
                    },
                    selected=row["id"] if row and action != "get" else None,
                )
        except (ValueError, OSError) as exc:
            from .webui import ERRORS

            return tool_result(
                "wake",
                {
                    "success": False,
                    "error": str(exc)
                    if isinstance(exc, ValueError)
                    else "wake_storage_unavailable",
                    "message": ERRORS.get(str(exc), "操作未完成，请核对预约参数"),
                },
            )

    @Tool(
        "neko_proactive_repeat",
        description="重复预约：在当前授权私聊每天定时或按固定间隔唤醒（如每隔N天）。",
        parameters=[
            ToolParameterInfo(
                name="action",
                description="每个私聊一份。get查看；set新建或修改（省略项不变，暂停不解除）；pause暂停；resume继续；delete删除",
                enum_values=["get", "set", "pause", "resume", "delete"],
            ),
            ToolParameterInfo(
                name="interval_minutes",
                description="固定间隔1～10080分钟：5分钟填5，2小时填120，2天填2880；与local_time二选一",
                param_type=ToolParamType.INTEGER,
                required=False,
            ),
            ToolParameterInfo(
                name="local_time",
                description="每天北京时间HH:MM，如21:00；与interval_minutes二选一，不支持按星期或月份",
                required=False,
            ),
            ToolParameterInfo(
                name="intent",
                description="1～240字的话题或依据，不是预写的回复。首次set必填，修改省略保留",
                required=False,
            ),
        ],
        platforms=["qq", "telegram"],
        chat_scope="private",
        trusted_context=CONTRACT,
    )
    async def private_repeat(
        self,
        action="get",
        kind="",
        interval_minutes=0,
        local_time="",
        timezone="",
        intent="",
        at="",
        **kwargs,
    ):
        from .webui import tool_result

        # Same trusted caller path; never accept a model-supplied target/session.
        if action not in ("get", "set", "pause", "resume", "delete"):
            return tool_result(
                "repeat",
                {
                    "success": False,
                    "message": "请选择get、set、pause、resume或delete",
                    "error": "invalid_action",
                },
            )
        async with self._wake_lock:
            probe = await self._repeat_identity(kwargs)
            if not probe:
                return tool_result(
                    "repeat", {"success": False, "message": "暂时无法确认当前授权私聊"}
                )
            target, session = probe
            try:
                plan = self._change_wake_locked(
                    "repeat_" + action,
                    target,
                    session,
                    repeat_fields={
                        "kind": kind,
                        "interval_minutes": interval_minutes,
                        "local_time": local_time,
                        "timezone": timezone,
                        "intent": intent,
                        "at": at,
                    },
                    simple=not timezone,
                )
                current = plan["current"] if plan else None
                return tool_result(
                    "repeat",
                    {
                        "success": True,
                        "message": {
                            "get": "重复计划",
                            "set": "重复计划已保存",
                            "pause": "重复计划已暂停",
                            "resume": "重复计划已启用",
                            "delete": "重复计划已删除",
                        }[action],
                        "repeat": plan,
                        "next_at": current["at"]
                        if plan and plan["enabled"] and action != "delete"
                        else None,
                    },
                    selected=action,
                )
            except (ValueError, OSError) as exc:
                from .webui import ERRORS

                return tool_result(
                    "repeat",
                    {
                        "success": False,
                        "message": ERRORS.get(str(exc), "操作未完成，请核对重复计划的参数"),
                        "error": str(exc)
                        if isinstance(exc, ValueError)
                        else "wake_storage_unavailable",
                    },
                )

    async def _repeat_identity(self, kwargs):
        host = kwargs.get("_host_context")
        if (
            not self._wake_ready
            or not self._automatic_enabled()
            or not isinstance(host, dict)
            or host.get("contract") != CONTRACT
            or host.get("platform") not in ("qq", "telegram")
            or host.get("group_id")
        ):
            return None
        target, session = host.get("user_id"), host.get("session_id")
        if (
            not text(target, 128)
            or not text(session, 128)
            or host.get("stream_id") != session
            or target != target.strip()
            or session != session.strip()
        ):
            return None
        account = self._bot_qq
        if host["platform"] == "telegram":
            account = self.config.target.telegram_account_id
            try:
                target = telegram_key(account, target)
            except ValueError:
                return None
        elif target.startswith("telegram:"):
            return None
        if host.get("account_id") and host["account_id"] != account:
            return None
        epoch = self._management_epoch
        try:
            async with asyncio.timeout(7):
                actual = await self._management_stream(target, False, session=session)
        except Exception:
            return None
        state = ChatStreamState(session, target)
        if (
            not self._wake_ready
            or not self._automatic_enabled()
            or not self._is_authorized(state, target)
            or epoch != self._management_epoch
            or not actual
            or actual["session"] != session
        ):
            return None
        return target, session

    @Tool(
        "neko_proactive_dayplan",
        description="在当前授权的 QQ 私聊安排今天稍后关注的事。",
        parameters=[
            ToolParameterInfo(
                name="action",
                description="get查看；add新增，每天最多6项；update修改、cancel取消，只能操作未到点且未提交的事项",
                enum_values=["get", "add", "update", "cancel"],
            ),
            ToolParameterInfo(
                name="at",
                description="今天北京时间HH:MM，如21:30；至少1分钟后，不能设置明天或以后。add必填，update省略保留",
                required=False,
            ),
            ToolParameterInfo(
                name="intent",
                description="1～240字的事项和依据。add必填，update省略保留；计划不代表已做过",
                required=False,
            ),
            ToolParameterInfo(
                name="item_id",
                description="get返回的完整事项ID；update/cancel必填，add不填",
                required=False,
            ),
            ToolParameterInfo(
                name="version",
                description="get返回的该事项版本；update/cancel必填，add不填",
                required=False,
            ),
        ],
        platforms=["qq"],
        chat_scope="private",
        trusted_context=CONTRACT,
    )
    async def private_dayplan(
        self, action="get", at="", timezone="", intent="", item_id="", version="", **kwargs
    ):
        from .dayplan import get_day
        from .webui import ERRORS, tool_result

        selected = None
        try:
            async with self._wake_lock:
                epoch = self._management_epoch
                host = kwargs.get("_host_context")
                if not isinstance(host, dict) or host.get("platform") != "qq":
                    raise ValueError("private_chat_not_authorized")
                identity = await self._repeat_identity(kwargs)
                if not identity:
                    raise ValueError("trusted_private_context_required")
                target, session = identity
                actual = await self._management_stream(target, False)
                state = ChatStreamState(session, target)
                if (
                    not actual
                    or actual["session"] != session
                    or epoch != self._management_epoch
                    or not self._wake_ready
                    or not self._automatic_enabled()
                    or not self._is_authorized(state, target)
                ):
                    raise ValueError("trusted_private_context_required")
                if action == "get":
                    result = get_day(
                        self._get_wakes().read(),
                        target,
                        session,
                        time.time(),
                        timezone or DEFAULT_ZONE,
                    )
                elif action in ("add", "update", "cancel"):
                    changed = self._change_wake_locked(
                        "day_" + action,
                        target,
                        session,
                        day_fields={
                            "at": at,
                            "timezone": timezone,
                            "intent": intent,
                            "item_id": item_id,
                            "version": version,
                        },
                        simple=not timezone,
                    )
                    selected = changed["id"]
                    result = get_day(self._get_wakes().read(), target, session, time.time())
                else:
                    raise ValueError("invalid_action")
                return tool_result(
                    "dayplan",
                    {
                        "success": True,
                        "message": {
                            "get": "今天日程",
                            "add": "事项已保存",
                            "update": "事项已修改",
                            "cancel": "事项已取消",
                        }[action],
                        "dayplan": result,
                    },
                    selected=selected,
                )
        except (ValueError, OSError) as exc:
            return tool_result(
                "dayplan",
                {
                    "success": False,
                    "message": ERRORS.get(str(exc), "操作未完成，请核对日程参数"),
                    "error": str(exc)
                    if isinstance(exc, ValueError)
                    else "wake_storage_unavailable",
                },
            )

    def _change_wake_locked(
        self,
        action,
        target,
        session,
        at="",
        zone="",
        intent="",
        *,
        revision=None,
        partial=False,
        repeat_fields=None,
        day_fields=None,
        simple=False,
        item_id="",
        version="",
    ):
        """Both trusted model and authenticated admin use this lock-held mutation."""
        from .webui import wake_revision

        if not self._wake_ready:
            raise ValueError("wake_disabled")
        if self._wake_inflight == target and action not in ("get", "repeat_get", "day_get"):
            raise ValueError("wake_submission_inflight")
        if not self._plan_allowed(target):
            raise ValueError("private_chat_not_authorized")
        if action.startswith("day_") and target_identity(target)[0] != "qq":
            raise ValueError("telegram_dayplan_not_supported")
        store = self._get_wakes()
        data = store.read()
        row = data["slots"].get(target)
        repeat = data.get("repeats", {}).get(target)
        day = data.get("dayplans", {}).get(target)
        now = round(time.time(), 6)
        if revision is not None and revision != wake_revision(
            target, session, single_revision(data, target), repeat, day
        ):
            raise ValueError("stale_wake_revision")
        if action.startswith("day_"):
            from .dayplan import change_day

            simple_day = simple or (
                isinstance((day_fields or {}).get("at"), str) and len(day_fields["at"]) == 5
            )
            if simple_day:
                day_fields = dict(day_fields or {})
                zone = day["timezone"] if day else DEFAULT_ZONE
                day_fields["timezone"] = zone
            if action != "day_cancel" and not self._automatic_enabled():
                raise ValueError("wake_disabled")
            result = change_day(
                data,
                target,
                session,
                now,
                action,
                preserve_minute=partial,
                simple=simple_day,
                **(day_fields or {}),
            )
            store.write(data)
            self._wake_event.set()
            return result
        if action.startswith("repeat_"):
            from .repeat import set_plan, change_plan

            if action in ("repeat_set", "repeat_resume") and not self._automatic_enabled():
                raise ValueError("wake_disabled")
            if repeat and repeat["session"] != session and action != "repeat_set":
                raise ValueError("session_changed")
            if action == "repeat_get":
                return repeat
            if action == "repeat_set":
                fields = dict(repeat_fields or {})
                if simple:
                    if fields.get("interval_minutes") and fields.get("local_time"):
                        raise ValueError("simple_repeat_choice")
                    fields["kind"] = (
                        "daily"
                        if fields.get("local_time")
                        else "interval"
                        if fields.get("interval_minutes")
                        else fields.get("kind", "")
                    )
                    # Intent-only edits preserve old anchors/timezones without migration.
                    fields["timezone"] = (
                        DEFAULT_ZONE
                        if fields.get("interval_minutes") or fields.get("local_time") or not repeat
                        else repeat["timezone"]
                    )
                    if fields.get("at"):
                        fields["at"] = simple_instant(fields["at"], now)
                plan = set_plan(data, target, session, now, **fields)
            else:
                plan = change_plan(data, target, action, time.time())
            store.write(data)
            self._wake_event.set()
            return plan
        from .dayplan import item_version

        if action == "set":
            action = "update" if item_id else "add"
        if action in ("update", "cancel"):
            if not text(item_id, 32) or not text(version, 64):
                raise ValueError("single_identity_required")
            row = next((r for r in singles(data, target) if r["id"] == item_id), None)
            if not row:
                raise ValueError("single_not_found")
            if row["session"] != session:
                raise ValueError("session_changed")
            if version != item_version(row):
                raise ValueError("stale_wake_revision")
            if (
                row["status"] not in PENDING
                and not (action == "cancel" and row["status"] == "cancelled")
            ) or (action == "update" and row["due"] <= now):
                raise ValueError("single_future_only")
        if action in ("add", "update"):
            if action == "add":
                row = None
                if item_id or version:
                    raise ValueError("add_identity_not_allowed")
            partial = action == "update"
            if simple and at:
                at, zone = simple_instant(at, now), DEFAULT_ZONE
            if not self._automatic_enabled():
                raise ValueError("wake_disabled")
            if partial and row and row["status"] in PENDING and at and zone == row["timezone"]:
                moment = datetime.fromisoformat(at)
                if moment.utcoffset() is not None and int(moment.timestamp() // 60) == int(
                    row["due"] // 60
                ):
                    at = ""  # Prefilled minute unchanged: edit purpose without moving a blocked occurrence.
            keep_time = (
                partial
                and row
                and row["status"] in PENDING
                and row["session"] == session
                and not at
            )
            if partial and row and row["status"] in PENDING and row["session"] == session:
                at, zone, intent = at or row["at"], zone or row["timezone"], intent or row["intent"]
            row = store.set(
                data,
                target,
                session,
                at,
                zone,
                intent,
                now,
                keep_time=bool(keep_time),
                wake_id=row["id"] if row else "",
            )
        elif action == "cancel":
            if row and row["status"] in PENDING:
                row.update(status="cancelled", block="")
                store.write(data)
        elif action == "get":
            row = selected_single(data, target, session)
        else:
            raise ValueError("invalid_action")
        if action != "get":
            self._wake_event.set()
        return row

    @API("wake_overview", description="只读主动检查与私聊预约管理状态", public=False)
    async def wake_overview(self):
        return await self.management_snapshot()

    @API("wake_save", description="管理员新增或按ID修改当前授权私聊预约", public=False)
    async def wake_save(
        self,
        target="",
        session="",
        revision="",
        at="",
        timezone="",
        intent="",
        item_id="",
        version="",
    ):
        return await self.management_change(
            "set", target, session, revision, at, timezone, intent, item_id=item_id, version=version
        )

    @API("wake_cancel", description="管理员取消当前授权私聊的待执行预约，不重放", public=False)
    async def wake_cancel(self, target="", session="", revision="", item_id="", version=""):
        return await self.management_change(
            "cancel", target, session, revision, item_id=item_id, version=version
        )

    @API("wake_edit", description="认证管理页编辑单次/重复计划；无执行或重放操作", public=False)
    async def wake_edit(
        self,
        action="",
        target="",
        session="",
        revision="",
        at="",
        when="",
        timezone="",
        intent="",
        kind="",
        interval_minutes=0,
        local_time="",
        item_id="",
        version="",
    ):
        from .webui import wall_instant, ERRORS

        try:
            if action not in (
                "single_save",
                "single_cancel",
                "single_delete",
                "repeat_set",
                "repeat_pause",
                "repeat_resume",
                "repeat_delete",
                "day_add",
                "day_update",
                "day_cancel",
                "day_delete",
            ):
                raise ValueError("invalid_action")
            if action in ("single_save", "day_add", "day_update") and when:
                if at:
                    raise ValueError("invalid_management_request")
                at = (
                    when
                    if action.startswith("day_") and len(when) == 5
                    else wall_instant(when, timezone or DEFAULT_ZONE)
                )
            if action in ("single_delete", "day_delete"):
                result = await self.management_change(
                    action, target, session, revision, item_id=item_id, version=version
                )
            elif action.startswith("day_"):
                result = await self.management_change(
                    action,
                    target,
                    session,
                    revision,
                    day_fields={
                        "at": at,
                        "timezone": timezone,
                        "intent": intent,
                        "item_id": item_id,
                        "version": version,
                    },
                )
            elif action.startswith("repeat_"):
                result = await self.management_change(
                    action,
                    target,
                    session,
                    revision,
                    repeat_fields={
                        "at": at,
                        "timezone": timezone,
                        "intent": intent,
                        "kind": kind,
                        "interval_minutes": interval_minutes,
                        "local_time": local_time,
                    },
                )
            else:
                result = await self.management_change(
                    "set" if action == "single_save" else "cancel",
                    target,
                    session,
                    revision,
                    at,
                    timezone,
                    intent,
                    item_id=item_id,
                    version=version,
                )
            return result
        except (ValueError, OSError) as exc:
            return {
                "success": False,
                "message": ERRORS.get(
                    str(exc), str(exc) if isinstance(exc, ValueError) else "预约存储不可用"
                ),
            }

    @staticmethod
    def _expire_wake(row, plan, dayplan, now) -> bool:
        from .dayplan import rotate
        from .repeat import advance, expires

        if plan:
            if now < expires(plan):
                return False
            advance(plan, now, "expired", "repeat_window_missed")
        elif dayplan and rotate(dayplan, now):
            return True
        elif now >= row["due"] + 86400:
            row.update(status="expired", block="blocked_24h")
        else:
            return False
        return True

    async def _run_wakes(self):
        async with self._wake_lock:
            if not self._wake_ready or not self._automatic_enabled() or self._wake_inflight:
                return
            store = self._get_wakes()
            data = store.read()
            from .repeat import advance
            from .dayplan import rotate, active_items

            jobs = [(target, row, None, None) for target, row in all_singles(data)]
            for target, dayplan in data.get("dayplans", {}).items():
                changed = rotate(dayplan, time.time())
                if changed:
                    store.write(data)
                jobs.extend(
                    (target, row, None, dayplan)
                    for row in dayplan["items"].values()
                    if row["status"] in PENDING
                )
            jobs.extend(
                (target, plan["current"], plan, None)
                for target, plan in data.get("repeats", {}).items()
                if plan["enabled"]
            )
            for target, row, plan, dayplan in sorted(
                jobs, key=lambda item: (item[1]["due"], not item[3])
            ):
                now = time.time()
                if row["status"] not in PENDING:
                    continue
                state = self._states.get((False, target))
                if not self._is_authorized(ChatStreamState(row["session"], target), target) or (
                    state and state.stream_id and row["session"] != state.stream_id
                ):
                    row.update(status="revoked", block="authorization_or_session_changed")
                    if plan:
                        plan.update(enabled=False, state="revoked")
                    store.write(data)
                    continue
                if self._expire_wake(row, plan, dayplan, now):
                    store.write(data)
                    continue
                if row["due"] > now or row["retry"] > now:
                    continue
                if not state or not state.stream_id:
                    row.update(status="blocked", block="session_unavailable", retry=now + 60)
                    store.write(data)
                    continue
                if (plan or dayplan) and any(
                    r["status"] in PENDING and r["session"] == state.stream_id
                    for r in singles(data, target)
                ):
                    row.update(status="blocked", block="single_priority", retry=now + 60)
                    store.write(data)
                    continue
                if dayplan:
                    nearby = [
                        r
                        for r in active_items(data, target)
                        if r["status"] in PENDING
                        and r["session"] == state.stream_id
                        and r["due"] <= row["due"] + 60
                    ]
                    merge_at = max((r["due"] for r in nearby), default=row["due"])
                    if merge_at > now:
                        row.update(status="blocked", block="day_merge_wait", retry=merge_at)
                        store.write(data)
                        continue
                if plan and any(
                    r["status"] in PENDING
                    and r["session"] == state.stream_id
                    and r["due"] <= now + 60
                    for r in active_items(data, target)
                ):
                    advance(plan, now, "expired", "dayplan_priority")
                    store.write(data)
                    continue
                self._note_check(state, "appointment")
                # Query session fresh; config/lifecycle may change during Host reads.
                resolved = await self._resolve_session_id(target, False)
                if not self._wake_ready or not self._automatic_enabled():
                    return
                if not self._is_authorized(state, target) or (
                    resolved is not None and resolved != row["session"]
                ):
                    row.update(status="revoked", block="authorization_or_session_changed")
                    if plan:
                        plan.update(enabled=False, state="revoked")
                    store.write(data)
                    continue
                # All rule reads occur after async Host lookups, using the latest
                # config/time. A hot change must not open a stale admission window.
                now = time.time()
                if self._expire_wake(row, plan, dayplan, now):
                    store.write(data)
                    continue
                if resolved is None:
                    row.update(status="blocked", block="session_unavailable", retry=now + 60)
                    store.write(data)
                    continue
                target_ready_at = self._target_guard(data, target)
                retry_at = max(target_ready_at, data["last_dispatch"] + 60)
                if now < retry_at:
                    block = "safety_spacing" if now < target_ready_at else "dispatch_spacing"
                    self._note_check(state, block)
                    row.update(status="blocked", block=block, retry=retry_at)
                    store.write(data)
                    continue
                # Commit the uncertainty boundary BEFORE any Host submission.
                # Cancellation, process loss, malformed results never replay this ID.
                row.update(
                    status="unknown",
                    last_outcome="unknown",
                    attempted=now,
                    block="",
                    task="",
                    shown=False,
                )
                if dayplan:
                    merged = [
                        r
                        for r in active_items(data, target)
                        if r["status"] in PENDING
                        and r["due"] <= now
                        and r["session"] == state.stream_id
                    ]
                    if row not in merged:
                        merged.append(row)
                    for member in merged:
                        member.update(
                            status="unknown",
                            last_outcome="unknown",
                            attempted=now,
                            block="",
                            task="",
                            shown=False,
                            batch_id=row["id"],
                        )
                    dayplan["attempted"] = now
                data["last_dispatch"] = now
                if plan:
                    retain_wake_attempts(data, target, (plan["last"],), now)
                    plan["attempted"] = now
                    advance(plan, now)
                store.write(data)
                self._record_submission(state, "unknown", "appointment", now)
                wake_id = row["id"]
                intent = self._intent_for(state)
                reason = self.config.intent.reason
                self._wake_inflight = target
                # Host can run our blocking Planner hook before RPC acknowledgement.
                # Never hold its storage lock across that bidirectional boundary.
                self._wake_lock.release()
                result = None
                try:
                    result = await self.ctx.maisaka.proactive.trigger(
                        stream_id=state.stream_id,
                        intent=intent,
                        reason=reason,
                        metadata={
                            "source": "lonelymai",
                            "target_id": state.user_id,
                            "platform": state.platform,
                            "account_id": state.account_id or self._bot_qq,
                            "chat_kind": "private",
                            "neko_wake_id": wake_id,
                        },
                    )
                except Exception:
                    self.ctx.logger.warning("私聊预约提交结果未知；不自动重放")
                finally:
                    await self._wake_lock.acquire()
                    self._wake_inflight = None
                # The hook/another target's admin write can have changed the index.
                # Reread, update only this immutable occurrence, never stale overwrite.
                data = store.read()
                row = self._find_wake(data, target, wake_id)
                if row is None:
                    return
                batch = (
                    [r for r in self._wake_records(data, target) if r.get("batch_id") == wake_id]
                    if dayplan
                    else [row]
                )
                for member in batch:
                    if isinstance(result, dict) and result.get("success") is True:
                        member["status"] = "submitted"
                        member["last_outcome"] = "submitted"
                        task = result.get("task_id")
                        if (
                            text(task, 160)
                            and task.startswith("proactive:neko.proactive:")
                            and not member["task"]
                        ):
                            member["task"] = task
                    elif isinstance(result, dict) and result.get("success") is False:
                        member["status"] = "rejected"
                        member["last_outcome"] = "rejected"
                store.write(data)
                self._record_submission(state, row["status"], "appointment", now)
                return  # One admitted Host dispatch per pass; reread next pass.

    @staticmethod
    def _wake_records(data, target):
        slot = data["slots"].get(target)
        plan = data.get("repeats", {}).get(target)
        day = data.get("dayplans", {}).get(target)
        return [
            row
            for row in (
                *singles(data, target),
                slot.get("repeat_last") if slot else None,
                plan.get("last") if plan else None,
                *(day["items"].values() if day else []),
                *(day["retained"] if day else []),
                *data.get("retained_wakes", {}).get(target, {}).values(),
            )
            if row
        ]

    @staticmethod
    def _find_wake(data, target, wake_id):
        for row in LonelyMaiPlugin._wake_records(data, target):
            if row and row["id"] == wake_id:
                return row
        return None

    def _wake_delay(self):
        now = time.time()
        data = self._get_wakes().read()
        rows = [
            *(row for _, row in all_singles(data)),
            *(plan["current"] for plan in data.get("repeats", {}).values() if plan["enabled"]),
            *(row for day in data.get("dayplans", {}).values() for row in day["items"].values()),
        ]
        delay = min(
            (max(r["due"], r["retry"]) - now for r in rows if r["status"] in PENDING),
            default=86400,
        )
        return delay if delay > 0 else 1

    @staticmethod
    def _next_regular_deadline(cadence: Tuple[int, int]) -> RegularCheckDeadline:
        interval, jitter = cadence
        offset = random.randint(-jitter, jitter) if jitter > 0 else 0
        delay = max(1, interval + offset) * 60
        return RegularCheckDeadline(cadence, time.monotonic() + delay, time.time() + delay)

    def _next_regular_at(self, is_group: bool) -> Optional[float]:
        deadline = self._regular_deadlines.get(is_group)
        return deadline.wall_at if deadline else None

    async def _schedule_loop(self) -> None:
        cfg = self.config
        # Saving one interval leaves the other side's next check in place.
        previous = self._regular_deadlines
        deadlines = self._regular_deadlines = {}
        for is_group, targets in (
            (True, cfg.target.allowed_groups),
            (False, cfg.target.allowed_friends),
        ):
            if not targets:
                continue
            cadence = cfg.scheduler.cadence_for(is_group)
            old = previous.get(is_group)
            if old is None:
                deadlines[is_group] = RegularCheckDeadline(cadence, 0, None)
            elif old.cadence == cadence:
                deadlines[is_group] = old
            else:
                deadlines[is_group] = self._next_regular_deadline(cadence)
        while True:
            try:
                if not self.config.plugin.enabled or not self.config.scheduler.enabled:
                    await asyncio.sleep(60)
                    continue

                self._scheduler_phase = "resolving"
                self._next_pass_at = None
                self._wake_event.clear()
                await self._init_target_streams()
                if not any(state.stream_id for state in self._states.values()):
                    await self._run_wakes()
                    self._scheduler_phase = "unresolved"
                    self._next_pass_at = time.time() + 15
                    self.ctx.logger.warning("没有可用目标流，15 秒后重新解析")
                    await asyncio.sleep(15)
                    continue

                now = time.monotonic()
                due = {kind for kind, deadline in deadlines.items() if deadline.monotonic_at <= now}
                self._scheduler_phase = "checking"
                for state in list(self._states.values()) if due else []:
                    if not state.stream_id or state.platform != "qq" or state.is_group not in due:
                        continue
                    target_id = state.target_id
                    allowed = (
                        self.config.target.allowed_groups
                        if state.is_group
                        else self.config.target.allowed_friends
                    )
                    if target_id not in allowed:
                        continue

                    try:
                        await self._check_and_trigger(state, target_id)
                    except Exception as e:
                        self.ctx.logger.error(f"[{target_id}] 检查异常: {e}", exc_info=True)

                for kind in due:
                    deadlines[kind] = self._next_regular_deadline(deadlines[kind].cadence)
                await self._run_wakes()
                next_regular = min(
                    (deadline.monotonic_at for deadline in deadlines.values()), default=float("inf")
                )
                sleep_seconds = min(max(1, next_regular - time.monotonic()), self._wake_delay())
                self._scheduler_phase = "waiting"
                self._next_pass_at = time.time() + sleep_seconds
                if self.config.log.scheduler_log:
                    self.ctx.logger.info(f"[调度器] 下次检查: +{int(sleep_seconds // 60)}min")
                try:
                    await asyncio.wait_for(self._wake_event.wait(), timeout=sleep_seconds)
                except TimeoutError:
                    pass

            except asyncio.CancelledError:
                break
            except Exception as e:
                self._scheduler_phase = "error"
                self._next_pass_at = time.time() + 60
                self.ctx.logger.error(f"调度器异常: {e}", exc_info=True)
                await asyncio.sleep(60)

    async def _check_and_trigger(self, state: ChatStreamState, target_id: str) -> None:
        if state.platform != "qq":
            return
        if not state.is_group:
            async with self._wake_lock:
                data = self._get_wakes().read()
                now = time.time()
                if (
                    self._wake_inflight
                    or self._near_plan(data, target_id, state.stream_id, now)
                    or now < max(self._target_guard(data, target_id), data["last_dispatch"] + 60)
                ):
                    self._note_check(state, "plan_spacing")
                    return
            # Never carry the storage mutex into Host RPC / Planner hooks.
        await self._check_default_and_trigger(state, target_id)

    def _near_plan(self, data, target, session, now):
        from .dayplan import active_items

        repeat = data.get("repeats", {}).get(target)
        rows = [
            *singles(data, target),
            repeat["current"] if repeat and repeat["enabled"] else None,
            *active_items(data, target),
        ]
        return any(
            row
            and row["status"] in PENDING
            and row["session"] == session
            and row["due"] <= now + 60
            for row in rows
        )

    async def _check_default_and_trigger(self, state: ChatStreamState, target_id: str) -> None:
        if state.platform != "qq":
            return
        cfg = self.config
        now = datetime.now()
        self._note_check(state, "checking")
        current_time = now.time()
        start = parse_time(cfg.scheduler.start_time)
        end = parse_time(cfg.scheduler.end_time)

        if not is_in_time_range(current_time, start, end):
            self._note_check(state, "activity_hours")
            self._skip(target_id, f"不在 {cfg.scheduler.start_time}-{cfg.scheduler.end_time}")
            return

        min_interval = cfg.scheduler.min_interval_between_chats * 60
        if (
            state.last_proactive_time
            and (now.timestamp() - state.last_proactive_time) < min_interval
        ):
            remain = int(min_interval - (now.timestamp() - state.last_proactive_time))
            self._note_check(state, "cooldown")
            self._skip(target_id, f"距上次主动还有 {remain} 秒")
            return

        isolation_seconds = cfg.scheduler.isolation_time * 60
        if isolation_seconds > 0:
            last_msg_time = await self._get_last_msg_time(state.stream_id)
            self._note_check(state, "checking", last_message=last_msg_time)
            if last_msg_time is not None and (now.timestamp() - last_msg_time) < isolation_seconds:
                self._skip(target_id, "隔离期未到")
                self._note_check(state, "isolation", last_message=last_msg_time)
                return

        if random.random() >= cfg.scheduler.probability:
            self._note_check(state, "probability")
            self._skip(target_id, f"概率未命中 ({cfg.scheduler.probability})")
            return

        self.ctx.logger.info(f"[{target_id}] 触发主动聊天")
        self._note_check(state, "eligible")
        guarded = not state.is_group and self._wake_ready
        if guarded:
            async with self._wake_lock:
                data = self._get_wakes().read()
                stamp = time.time()
                if (
                    self._wake_inflight
                    or not self._automatic_enabled()
                    or not self._is_authorized(state, target_id)
                    or self._near_plan(data, target_id, state.stream_id, stamp)
                    or stamp < max(self._target_guard(data, target_id), data["last_dispatch"] + 60)
                ):
                    self._note_check(state, "plan_spacing")
                    return
                # Same durable global 60s fence as explicit plans. No plan is
                # consumed or moved by a regular check, even on unknown RPCs.
                data["last_dispatch"] = stamp
                self._get_wakes().write(data)
                self._wake_inflight = target_id
        try:
            if await self._do_proactive_chat(state, target_id):
                state.last_proactive_time = now.timestamp()
        finally:
            if guarded:
                async with self._wake_lock:
                    self._wake_inflight = None

    # ========== 消息时间查询 ==========

    async def _get_last_msg_time(self, session_id: str) -> Optional[float]:
        """获取最近一条非 bot 消息的时间戳。"""
        try:
            end_ts = time.time()
            start_ts = end_ts - 3600 * 24 * 7
            raw = await self.ctx.message.get_by_time_in_chat(
                session_id,
                start_time=str(start_ts),
                end_time=str(end_ts),
                limit=1,
                limit_mode="latest",
                filter_mai=True,
            )
            if not isinstance(raw, list):
                return None

            for msg in raw:
                if not isinstance(msg, dict):
                    continue
                sender_id = self._get_msg_user_id(msg)
                if self._bot_qq and sender_id == self._bot_qq:
                    continue
                ts = msg.get("timestamp", 0)
                try:
                    return float(ts)
                except (TypeError, ValueError):
                    pass
            return None
        except Exception:
            return None

    # ========== 主动聊天核心 ==========

    @HookHandler(
        "maisaka.planner.before_request",
        name="lonelymai_latest_planner_task",
        mode=HookMode.BLOCKING,
        order=HookOrder.LATE,
        error_policy=ErrorPolicy.SKIP,
    )
    async def filter_planner_tasks(self, **kwargs):
        modified, removed = filter_request(kwargs)
        items = modified.get("items")
        offers = []
        if (
            isinstance(items, list)
            and self._wake_ready
            and self.config.plugin.enabled
            and self.config.life.enabled
        ):
            try:
                from .life_bridge import LifeBridge

                if self._life is None:
                    self._life = LifeBridge(self.ctx)
                async with asyncio.timeout(2):
                    for record in pending_offers(kwargs):
                        state = next(
                            (s for s in self._states.values() if s.stream_id == record["scope"]),
                            None,
                        )
                        if (
                            state is None
                            or state.platform != "qq"
                            or not self._is_authorized(state, state.target_id)
                        ):
                            continue
                        result = await self._life.call(
                            "prompt",
                            {
                                "session_id": record["scope"],
                                "receipt_id": record["receipt"],
                                "host_task": record["task"],
                            },
                        )
                        candidate = result.get("candidate")
                        if (
                            isinstance(candidate, dict)
                            and self._is_authorized(state, state.target_id)
                            and self.config.life.enabled
                        ):
                            offers.append(
                                (
                                    record["scope"],
                                    record["receipt"],
                                    {**candidate, "_intent": self._intent_for(state)},
                                )
                            )
            except Exception:
                pass  # Missing/expired state never resurrects an old candidate or sends anything.
        if offers:
            modified["items"] = inject_offers(items, offers)
        bili_offers = []
        if (
            isinstance(items, list)
            and self._wake_ready
            and self.config.plugin.enabled
            and self.config.bilibili.enabled
        ):
            try:
                from .bilibili_bridge import BilibiliBridge
                from .prompt_visibility import inject_bilibili_offers

                bridge = getattr(self, "_bilibili", None)
                if bridge is None:
                    bridge = self._bilibili = BilibiliBridge(self.ctx)
                async with asyncio.timeout(3):
                    for record in pending_offers(kwargs, source="bilibili"):
                        state = next(
                            (s for s in self._states.values() if s.stream_id == record["scope"]),
                            None,
                        )
                        if (
                            state is None
                            or state.platform != "qq"
                            or not self._is_authorized(state, state.target_id)
                        ):
                            continue
                        result = await bridge.call(
                            "prompt",
                            {
                                "session_id": record["scope"],
                                "receipt_id": record["receipt"],
                                "host_task": record["task"],
                            },
                        )
                        if (
                            isinstance(result.get("candidate"), dict)
                            and self._is_authorized(state, state.target_id)
                            and self.config.bilibili.enabled
                        ):
                            bili_offers.append(
                                (record["scope"], record["receipt"], result["candidate"])
                            )
                if bili_offers:
                    modified["items"] = inject_bilibili_offers(
                        modified.get("items", items), bili_offers
                    )
            except Exception:
                pass  # Source outage never grants another chat or resurrects material.
        wake_items = await self._wake_prompt(kwargs)
        if wake_items:
            modified["items"] = [*modified.get("items", []), *wake_items]
        if removed or offers or bili_offers or wake_items:
            return {"action": "continue", "modified_kwargs": modified}
        return None

    async def _wake_prompt(self, kwargs):
        from .prompt_visibility import EPHEMERAL, route_scopes, task_record
        from datetime import timezone

        if not self._wake_ready or not self._automatic_enabled():
            return []
        request_items = kwargs.get("items")
        if not isinstance(request_items, list):
            return []
        wake_tasks = [
            record for item in request_items if (record := task_record(item)) and record["wake"]
        ]
        if not wake_tasks:
            return []  # Ordinary/default requests must not wait on plan storage.
        scopes = route_scopes(kwargs)
        if not scopes:
            return []
        try:
            async with self._wake_lock:
                if not self._wake_ready or not self._automatic_enabled():
                    return []
                store = self._get_wakes()
                data = store.read()
                matched_rows = {}
                for target in target_keys(data):
                    state = self._states.get((False, target))
                    if (
                        state is None
                        or state.stream_id not in scopes
                        or not self._is_authorized(state, target)
                    ):
                        continue
                    rows = [
                        row
                        for row in self._wake_records(data, target)
                        if row["session"] == state.stream_id
                    ]
                    matched_rows.update({(row["session"], row["id"]): (row, rows) for row in rows})

                requested_at = time.time()
                timestamp = datetime.now(timezone.utc).isoformat()
                wake_items = []
                for record in wake_tasks:
                    scope = record["scope"] or kwargs.get("session_id", "")
                    match = matched_rows.get((scope, record["wake"]))
                    if match is None:
                        continue
                    row, rows = match
                    batch_id = row.get("batch_id")
                    if batch_id and batch_id != row["id"]:
                        continue  # Only the Host task's batch leader may claim a dayplan batch.
                    batch = (
                        [member for member in rows if member.get("batch_id") == batch_id]
                        if batch_id
                        else [row]
                    )
                    if any(
                        member["shown"]
                        or member["status"] not in ("unknown", "submitted")
                        or (member["task"] and member["task"] != record["task"])
                        or not 0 <= requested_at - member["attempted"] < WAKE_LEASE_SECONDS
                        for member in batch
                    ):
                        continue
                    for member in batch:
                        member.update(
                            task=record["task"], shown=True, planner_requested_at=requested_at
                        )
                    wake_items.append(
                        {
                            "item_type": "SystemMessageItem",
                            "meta": {
                                "item_id": EPHEMERAL + row["id"],
                                "logical_turn_id": None,
                                "timestamp": timestamp,
                            },
                            "parts": [
                                {
                                    "type": "text",
                                    "text": "到点的私聊预约（不是用户的新消息）："
                                    + json.dumps(
                                        {
                                            "session_id": scope,
                                            "at": row["at"],
                                            "timezone": row["timezone"],
                                            "intent": row["intent"]
                                            if len(batch) == 1
                                            else [member["intent"] for member in batch],
                                        },
                                        ensure_ascii=False,
                                    )
                                    + "。结合当前聊天判断是否还合适，可以不回复。不要把预约说成提醒已送达。",
                                }
                            ],
                        }
                    )
                if wake_items:
                    store.write(data)  # Consume all matches atomically, once per exact task/batch.
                return wake_items
        except (ValueError, OSError):
            self.ctx.logger.warning("私聊预约临时上下文不可用")
        return []

    @HookHandler(
        "maisaka.replyer.before_model_request",
        name="lonelymai_latest_replyer_task",
        mode=HookMode.BLOCKING,
        order=HookOrder.LATE,
        error_policy=ErrorPolicy.SKIP,
    )
    async def filter_replyer_tasks(self, **kwargs):
        return self._filter_proactive_request(kwargs)

    def _filter_proactive_request(self, kwargs):
        modified, removed = filter_request(kwargs)
        if not removed:
            return None
        self.ctx.logger.debug("本次请求过滤 %s 条旧主动任务，仅保留最新提示", removed)
        return {"action": "continue", "modified_kwargs": modified}

    def _intent_for(self, state: ChatStreamState) -> str:
        cfg = self.config.intent
        if state.is_group:
            return cfg.group_text.strip() or GROUP_PROACTIVE_INTENT
        return cfg.private_text.strip() or PRIVATE_PROACTIVE_INTENT

    def _is_authorized(self, state: ChatStreamState, target_id: str) -> bool:
        # Cached states preserve cooldowns, but are never an authorization source.
        if state.platform == "telegram":
            return (
                self.config.plugin.enabled
                and not state.is_group
                and bool(state.stream_id)
                and state.target_id == target_id
                and self._plan_allowed(target_id)
            )
        allowed = (
            self.config.target.allowed_groups
            if state.is_group
            else self.config.target.allowed_friends
        )
        return (
            self.config.plugin.enabled
            and bool(state.stream_id)
            and state.target_id == target_id
            and target_id in {str(value).strip() for value in allowed}
        )

    async def _do_proactive_chat(self, state: ChatStreamState, target_id: str) -> bool:
        """通过 Maisaka 主动触发 API 非显式注入意图到 Planner 上下文。

        群聊和私聊各选自己的意图，空白时使用各自默认。
        """
        if (
            state.platform != "qq"
            or not self._wake_ready
            or not self._is_authorized(state, target_id)
        ):
            self._skip(target_id, "插件已禁用或目标已撤权")
            return False
        candidate = None
        candidate_bridge = None
        reason = self.config.intent.reason
        metadata = {
            "source": "lonelymai",
            "target_id": target_id,
            "chat_kind": "group" if state.is_group else "private",
        }
        if self.config.life.enabled:
            try:
                from .life_bridge import LifeBridge

                if self._life is None:
                    self._life = LifeBridge(self.ctx)
                async with asyncio.timeout(3):
                    await self._life.flush()
                    candidate = await self._life.claim(state.stream_id)
                if candidate:
                    candidate_bridge = self._life
                    reason += '\n<neko_life_offer receipt_id="' + candidate["receipt_id"] + '"/>'
                    metadata["neko_life_receipt_id"] = candidate["receipt_id"]
            except Exception as exc:
                candidate = None
                self.ctx.logger.warning("Life候选获取或结算不可用: %s", type(exc).__name__)
        if self.config.bilibili.enabled:
            try:
                from .bilibili_bridge import BilibiliBridge

                bridge = getattr(self, "_bilibili", None)
                if bridge is None:
                    bridge = self._bilibili = BilibiliBridge(self.ctx)
                if candidate is None:
                    async with asyncio.timeout(3):
                        await bridge.flush()
                        candidate = await bridge.claim(state.stream_id)
                    if candidate:
                        candidate_bridge = bridge
                        reason += (
                            '\n<neko_bilibili_offer receipt_id="' + candidate["receipt_id"] + '"/>'
                        )
                        metadata["neko_bilibili_receipt_id"] = candidate["receipt_id"]
            except Exception as exc:
                self.ctx.logger.warning("B站阅读素材暂不可用: %s", type(exc).__name__)
        try:
            # Life I/O yields to config updates. Recheck immediately before Host I/O;
            # an already dispatched Host request cannot be recalled by this plugin.
            resolved = await self._resolve_session_id(target_id, state.is_group)
            if (
                not self._wake_ready
                or not self._is_authorized(state, target_id)
                or resolved != state.stream_id
            ):
                if candidate:
                    await candidate_bridge.update(candidate["receipt_id"], "released")
                return False
            result = await self.ctx.maisaka.proactive.trigger(
                stream_id=state.stream_id,
                intent=self._intent_for(state),
                reason=reason,
                metadata=metadata,
            )
            if candidate:
                task_id = (
                    result.get("task_id", "")
                    if isinstance(result, dict) and result.get("success") is True
                    else ""
                )
                if not isinstance(task_id, str) or not task_id.startswith(
                    "proactive:neko.proactive:"
                ):
                    task_id = ""
                try:
                    await candidate_bridge.update(
                        candidate["receipt_id"],
                        "submitted"
                        if task_id
                        else "released"
                        if isinstance(result, dict) and result.get("success") is False
                        else "unknown",
                        task_id,
                    )
                except Exception:
                    pass  # Durable lease/outbox prevents a second host trigger.
            if isinstance(result, dict) and result.get("success") is True:
                self._record_submission(state, "submitted", "default")
                self.ctx.logger.info(f"[{target_id}] 已注入 Planner 上下文")
                return True
            outcome = (
                "宿主拒绝"
                if isinstance(result, dict) and result.get("success") is False
                else "宿主结果未知"
            )
            self._record_submission(
                state,
                "rejected"
                if isinstance(result, dict) and result.get("success") is False
                else "unknown",
                "default",
            )
            self.ctx.logger.warning(f"[{target_id}] 主动触发失败: {outcome}")
            return False
        except Exception as e:
            self._record_submission(state, "unknown", "default")
            if candidate:
                try:
                    await candidate_bridge.update(candidate["receipt_id"], "unknown")
                except Exception:
                    pass
            self.ctx.logger.error(f"[{target_id}] 主动触发失败: {e}", exc_info=True)
            return False

    @HookHandler("send_service.after_send", name="lonelymai_life_receipt", mode=HookMode.OBSERVE)
    async def life_after_send(self, **kwargs):
        if not self._wake_ready or not self.config.life.enabled:
            return
        message = kwargs.get("message")
        if not isinstance(message, dict):
            return
        try:
            if self._life is None:
                from .life_bridge import LifeBridge

                self._life = LifeBridge(self.ctx)
            await self._life.after_send(
                str(message.get("session_id") or ""),
                kwargs.get("reply_message_id"),
                kwargs.get("sent"),
            )
        except Exception:
            pass  # Pending durable receipt can be retried; never resend content.

    def _skip(self, target_id: str, reason: str) -> None:
        if self.config.log.scheduler_log:
            self.ctx.logger.info(f"[{target_id}] 跳过: {reason}")

    @staticmethod
    def _get_msg_user_id(msg: dict) -> str:
        info = msg.get("message_info") or {}
        user = info.get("user_info") or {}
        return str(user.get("user_id", "") or "")

    # ========== 手动命令 ==========

    @Command(
        "lonelymai_trigger",
        description="手动唤醒当前授权的 QQ 聊天，不受自动检查条件限制。",
        pattern=r"^/saymai$",
    )
    async def cmd_trigger(self, stream_id: str = "", **kwargs):
        if not stream_id:
            return False, "无法获取当前会话 ID", True

        state = next((st for st in self._states.values() if st.stream_id == stream_id), None)
        if state is None or state.platform != "qq":
            return False, "当前会话未在白名单中", True

        success = await self._do_proactive_chat(state, state.target_id)
        if success:
            return True, "唤醒任务已接收", True
        else:
            return False, "未确认任务已接收，请先查看状态", True


def create_plugin():
    return LonelyMaiPlugin()
