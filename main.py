"""QQ 群签到插件 (AstrBot)

通过 OneBot API 调用 QQ 群签到功能，支持定时签到、一键签到、
智能通知和详细的统计功能。
"""

from __future__ import annotations

import asyncio
import json
import uuid
from datetime import datetime, timedelta
from pathlib import Path
from typing import Any, Dict, List, Optional

from astrbot.api import AstrBotConfig, logger
from astrbot.api.event import filter, AstrMessageEvent, MessageChain
from astrbot.api.star import Context, Star


class GroupCheckinPlugin(Star):
    """QQ 群签到插件"""

    def __init__(self, context: Context, config: AstrBotConfig):
        super().__init__(context)
        self.config = config

        # ── 配置读取 ──
        self.notify_on_success: bool = config.get("notify_on_success", True)
        self.notify_daily_report: bool = config.get("notify_daily_report", True)
        self.admin_qq: str = config.get("admin_qq", "")
        self.interval_seconds: int = config.get("interval_seconds", 5)

        # ── 数据目录 ──
        from astrbot.core.utils.astrbot_path import get_astrbot_data_path
        self.data_dir = Path(get_astrbot_data_path()) / "plugin_data" / "astrbot_plugin_group_checkin"
        self.data_dir.mkdir(parents=True, exist_ok=True)

        # ── 数据文件 ──
        self.tasks_file = self.data_dir / "scheduled_tasks.json"
        self.stats_file = self.data_dir / "statistics.json"
        self.dedup_file = self.data_dir / "dedup.json"

        # ── 加载数据 ──
        self.tasks: List[Dict[str, Any]] = self._load_json(self.tasks_file, [])
        self.stats: Dict[str, Any] = self._load_json(self.stats_file, {
            "total_checkins": 0,
            "total_success": 0,
            "total_failed": 0,
            "daily": {},
        })
        self.dedup: Dict[str, str] = self._load_json(self.dedup_file, {})

        # ── 缓存 OneBot client（首次使用时填充）──
        self._cached_client = None

        # ── 调度器 ──
        self._scheduler_task: Optional[asyncio.Task] = None
        self._start_scheduler()

        logger.info("QQ 群签到插件已加载")

    # ═══════════════════════════════════════════════════════════════
    #  生命周期
    # ═══════════════════════════════════════════════════════════════

    async def terminate(self):
        """插件卸载/停用时调用"""
        if self._scheduler_task and not self._scheduler_task.done():
            self._scheduler_task.cancel()
        self._save_all()
        logger.info("QQ 群签到插件已停止")

    # ═══════════════════════════════════════════════════════════════
    #  OneBot 客户端 & API
    # ═══════════════════════════════════════════════════════════════

    def _get_onebot_client(self, event: Optional[AstrMessageEvent] = None):
        """获取 OneBot 客户端实例（event.bot → 缓存 → 平台管理器）"""
        if event is not None:
            try:
                client = event.bot
                if client is not None:
                    self._cached_client = client
                    return client
            except Exception:
                pass

        if self._cached_client is not None:
            return self._cached_client

        try:
            from astrbot.core.platform.sources.aiocqhttp.aiocqhttp_platform_adapter import AiocqhttpAdapter
            platforms = self.context.platform_manager.get_insts()
            for p in platforms:
                if isinstance(p, AiocqhttpAdapter):
                    client = p.get_client()
                    if client is not None:
                        self._cached_client = client
                        return client
        except Exception as e:
            logger.warning(f"从平台管理器获取 OneBot 客户端失败: {e}")

        return None

    async def _call_onebot(self, action: str, event: Optional[AstrMessageEvent] = None, **kwargs) -> Any:
        """通用 OneBot API 调用"""
        client = self._get_onebot_client(event)
        if client is None:
            raise RuntimeError("无法获取 OneBot 客户端，请确认 aiocqhttp 适配器已启用")

        if hasattr(client, 'call_action') and callable(getattr(client, 'call_action', None)):
            return await client.call_action(action, **kwargs)
        elif hasattr(client, 'api') and hasattr(client.api, 'call_action'):
            return await client.api.call_action(action, **kwargs)
        else:
            raise AttributeError(f"OneBot 客户端不支持 call_action: {type(client).__name__}")

    async def _get_all_group_ids(self, event: Optional[AstrMessageEvent] = None) -> List[str]:
        """通过 OneBot API 获取 bot 所在的所有群号"""
        try:
            resp = await self._call_onebot('get_group_list', event=event)
            # resp 可能是 list 或 dict（带 data 包装）
            groups = resp if isinstance(resp, list) else resp.get('data', resp) if isinstance(resp, dict) else []
            group_ids = [str(g['group_id']) for g in groups if 'group_id' in g]
            logger.info(f"获取到 {len(group_ids)} 个群: {group_ids}")
            return group_ids
        except Exception as e:
            logger.error(f"获取群列表失败: {e}")
            raise

    async def _call_group_sign(self, group_id: str, event: Optional[AstrMessageEvent] = None) -> bool:
        """调用 set_group_sign 执行群签到"""
        gid = int(group_id)
        logger.info(f"调用 set_group_sign: group_id={gid}")
        resp = await self._call_onebot('set_group_sign', event=event, group_id=gid)
        logger.info(f"set_group_sign 返回: {resp}")
        return True

    # ═══════════════════════════════════════════════════════════════
    #  调度器
    # ═══════════════════════════════════════════════════════════════

    def _start_scheduler(self):
        """启动后台调度任务，每分钟检查一次定时任务"""

        async def _scheduler_loop():
            last_executed_minute = ""
            while True:
                try:
                    now = datetime.now()
                    current_minute = now.strftime("%H:%M")

                    if current_minute != last_executed_minute:
                        for task in self.tasks:
                            if task.get("time") == current_minute:
                                logger.info(f"定时签到触发: {current_minute}")
                                # 动态获取所有群
                                try:
                                    group_ids = await self._get_all_group_ids()
                                except Exception as e:
                                    logger.error(f"定时签到获取群列表失败: {e}")
                                    last_executed_minute = current_minute
                                    continue

                                await self._execute_checkin(
                                    group_ids=group_ids,
                                    notify=True,
                                    source=f"定时 {current_minute}",
                                )
                                last_executed_minute = current_minute

                    # 每天 00:05 发送昨日报告
                    if current_minute == "00:05" and self.notify_daily_report:
                        yesterday = (now - timedelta(days=1)).strftime("%Y-%m-%d")
                        await self._send_daily_report(yesterday)

                    await asyncio.sleep(30)
                except asyncio.CancelledError:
                    break
                except Exception as e:
                    logger.warning(f"签到调度器异常: {e}")
                    await asyncio.sleep(60)

        try:
            self._scheduler_task = asyncio.get_event_loop().create_task(_scheduler_loop())
        except Exception as e:
            logger.warning(f"启动调度器失败: {e}")

    # ═══════════════════════════════════════════════════════════════
    #  核心签到逻辑
    # ═══════════════════════════════════════════════════════════════

    async def _execute_checkin(
        self,
        group_ids: List[str],
        notify: bool = False,
        source: str = "手动",
        event: Optional[AstrMessageEvent] = None,
    ) -> str:
        """执行群签到（内部调用，不回复消息）"""
        today = datetime.now().strftime("%Y-%m-%d")
        now_str = datetime.now().strftime("%H:%M:%S")
        results = []
        success_count = 0
        skip_count = 0
        fail_count = 0

        for group_id in group_ids:
            dedup_key = f"{today}:{group_id}"
            if dedup_key in self.dedup:
                results.append(f"  群 {group_id}: ⏭️ 今日已签到")
                skip_count += 1
                continue

            try:
                await self._call_group_sign(group_id, event)
                self.dedup[dedup_key] = now_str
                self._record_stats(today, group_id, True, now_str, source)
                results.append(f"  群 {group_id}: ✅ 签到成功")
                success_count += 1
                logger.info(f"群签到成功: {group_id} ({source})")
            except Exception as e:
                self._record_stats(today, group_id, False, now_str, source)
                results.append(f"  群 {group_id}: ❌ 签到失败 ({e})")
                fail_count += 1
                logger.warning(f"群签到失败: {group_id} - {e}")

            if len(group_ids) > 1:
                await asyncio.sleep(self.interval_seconds)

        header = f"📋 签到结果 [{source}] {now_str}"
        summary = f"✅{success_count} ⏭️{skip_count} ❌{fail_count} / 共{len(group_ids)}个群"
        result_text = f"{header}\n{summary}\n{'━' * 28}\n" + "\n".join(results)

        if notify and self.notify_on_success:
            await self._notify_admin(result_text)

        self._save_all()
        return result_text

    async def _execute_checkin_with_reply(
        self,
        group_ids: List[str],
        source: str,
        event: AstrMessageEvent,
    ):
        """执行群签到并回复（用于命令处理）"""
        today = datetime.now().strftime("%Y-%m-%d")
        now_str = datetime.now().strftime("%H:%M:%S")
        results = []
        success_count = 0
        skip_count = 0
        fail_count = 0

        for group_id in group_ids:
            dedup_key = f"{today}:{group_id}"
            if dedup_key in self.dedup:
                results.append(f"  群 {group_id}: ⏭️ 今日已签到")
                skip_count += 1
                continue

            try:
                await self._call_group_sign(group_id, event)
                self.dedup[dedup_key] = now_str
                self._record_stats(today, group_id, True, now_str, source)
                results.append(f"  群 {group_id}: ✅ 签到成功")
                success_count += 1
                logger.info(f"群签到成功: {group_id} ({source})")
            except Exception as e:
                self._record_stats(today, group_id, False, now_str, source)
                results.append(f"  群 {group_id}: ❌ 签到失败 ({e})")
                fail_count += 1
                logger.warning(f"群签到失败: {group_id} - {e}")

            if len(group_ids) > 1:
                await asyncio.sleep(self.interval_seconds)

        header = f"📋 签到结果 [{source}] {now_str}"
        summary = f"✅{success_count} ⏭️{skip_count} ❌{fail_count} / 共{len(group_ids)}个群"
        result_text = f"{header}\n{summary}\n{'━' * 28}\n" + "\n".join(results)

        if self.notify_on_success:
            await self._notify_admin(result_text)

        yield event.plain_result(result_text)
        self._save_all()

    # ═══════════════════════════════════════════════════════════════
    #  命令处理 - 签到指令
    # ═══════════════════════════════════════════════════════════════

    @filter.command("立即打卡")
    @filter.permission_type(filter.PermissionType.ADMIN)
    async def cmd_checkin_now(self, event: AstrMessageEvent, group_id: str = ""):
        """立即签到。用法：/立即打卡 [群号]"""
        if group_id:
            async for r in self._execute_checkin_with_reply([group_id], "手动指定", event):
                yield r
        else:
            current_group = self._get_current_group_id(event)
            if not current_group:
                yield event.plain_result("❌ 请在群聊中使用，或指定群号：/立即打卡 <群号>")
                return
            async for r in self._execute_checkin_with_reply([current_group], "当前群", event):
                yield r

    @filter.command("一键打卡")
    @filter.permission_type(filter.PermissionType.ADMIN)
    async def cmd_checkin_all(self, event: AstrMessageEvent):
        """一键签到所有群组"""
        yield event.plain_result("⚡ 正在获取群列表并开始签到...")
        try:
            group_ids = await self._get_all_group_ids(event)
        except Exception as e:
            yield event.plain_result(f"❌ 获取群列表失败: {e}")
            return

        if not group_ids:
            yield event.plain_result("❌ Bot 当前未加入任何群")
            return

        async for r in self._execute_checkin_with_reply(group_ids, "一键签到", event):
            yield r

    # ═══════════════════════════════════════════════════════════════
    #  命令处理 - 定时任务管理
    # ═══════════════════════════════════════════════════════════════

    @filter.command("添加打卡")
    @filter.permission_type(filter.PermissionType.ADMIN)
    async def cmd_add_task(self, event: AstrMessageEvent, time: str = ""):
        """添加定时签到任务。用法：/添加打卡 <HH:MM>"""
        if not time or not self._validate_time(time):
            yield event.plain_result(
                "❌ 用法：/添加打卡 <时间HH:MM>\n"
                "示例：/添加打卡 09:00\n"
                "将自动签到 Bot 所在的所有群"
            )
            return

        # 检查是否已存在相同时刻的任务
        for task in self.tasks:
            if task.get("time") == time:
                yield event.plain_result(f"⚠️ 每天 {time} 的定时任务已存在，无需重复添加")
                return

        task = {
            "id": str(uuid.uuid4())[:8],
            "time": time,
            "created_at": datetime.now().isoformat(),
        }
        self.tasks.append(task)
        self.tasks.sort(key=lambda t: t.get("time", ""))
        self._save_all()

        yield event.plain_result(
            f"✅ 定时签到任务已添加\n"
            f"⏰ 时间：每天 {time}\n"
            f"👥 范围：Bot 所在的所有群\n"
            f"💡 到时自动通过 API 获取最新群列表"
        )

    @filter.command("查看打卡")
    @filter.permission_type(filter.PermissionType.ADMIN)
    async def cmd_view_tasks(self, event: AstrMessageEvent):
        """查看所有定时签到任务"""
        if not self.tasks:
            yield event.plain_result("📭 暂无定时签到任务。使用 /添加打卡 <HH:MM> 创建任务。")
            return

        lines = ["📋 定时签到任务列表", "━" * 28]
        for i, task in enumerate(self.tasks, 1):
            lines.append(f"{i}. ⏰ 每天 {task['time']} | 全部群 | ID: {task.get('id', '-')}")

        lines.append(f"\n共 {len(self.tasks)} 个任务")
        lines.append("💡 签到时自动获取 Bot 所在的所有群")
        yield event.plain_result("\n".join(lines))

    @filter.command("删除打卡")
    @filter.permission_type(filter.PermissionType.ADMIN)
    async def cmd_delete_task(self, event: AstrMessageEvent, time: str = ""):
        """删除定时签到任务。用法：/删除打卡 <HH:MM> 或 /删除打卡 all"""
        if not time:
            yield event.plain_result("❌ 用法：/删除打卡 <HH:MM> 或 /删除打卡 all")
            return

        if time.lower() == "all":
            count = len(self.tasks)
            self.tasks.clear()
            self._save_all()
            yield event.plain_result(f"✅ 已删除全部 {count} 个定时任务")
            return

        if not self._validate_time(time):
            yield event.plain_result("❌ 时间格式错误，请使用 HH:MM 格式，如 09:00")
            return

        before = len(self.tasks)
        self.tasks = [t for t in self.tasks if t.get("time") != time]
        removed = before - len(self.tasks)
        self._save_all()

        if removed:
            yield event.plain_result(f"✅ 已删除每天 {time} 的定时任务\n剩余 {len(self.tasks)} 个任务")
        else:
            yield event.plain_result(f"❌ 未找到每天 {time} 的定时任务")

    # ═══════════════════════════════════════════════════════════════
    #  命令处理 - 统计与帮助
    # ═══════════════════════════════════════════════════════════════

    @filter.command("打卡统计")
    @filter.permission_type(filter.PermissionType.ADMIN)
    async def cmd_statistics(self, event: AstrMessageEvent):
        """查看签到统计数据"""
        today = datetime.now().strftime("%Y-%m-%d")
        total = self.stats.get("total_checkins", 0)
        success = self.stats.get("total_success", 0)
        failed = self.stats.get("total_failed", 0)
        daily = self.stats.get("daily", {})

        lines = [
            "📊 签到统计", "━" * 28, "",
            "📈 总计：",
            f"  签到 {total} 次 | ✅{success} ❌{failed}",
            f"  成功率：{(success / total * 100):.1f}%" if total > 0 else "  成功率：N/A",
            "",
        ]

        today_data = daily.get(today, {})
        today_groups = today_data.get("groups", {})
        if today_groups:
            ok = sum(1 for g in today_groups.values() if g.get("success"))
            lines.append(f"📅 今日 ({today}): {ok}/{len(today_groups)} 成功")
            for gid, info in today_groups.items():
                status = "✅" if info.get("success") else "❌"
                t = info.get("time", "-")
                lines.append(f"  {status} 群 {gid} | {t}")
        else:
            lines.append(f"📅 今日 ({today})：暂无记录")

        lines.extend([
            "",
            f"📋 定时任务：{len(self.tasks)} 个",
            f"🔔 成功通知：{'开' if self.notify_on_success else '关'} | 每日报告：{'开' if self.notify_daily_report else '关'}",
        ])
        yield event.plain_result("\n".join(lines))

    @filter.command("打卡帮助")
    async def cmd_help(self, event: AstrMessageEvent):
        """显示打卡插件帮助信息"""
        yield event.plain_result(
            "🎯 QQ 群签到插件\n"
            "━━━━━━━━━━━━━━━━━━━━\n"
            "\n"
            "🎯 签到指令\n"
            "  /立即打卡\n"
            "    在群聊中为当前群签到\n"
            "  /立即打卡 <群号>\n"
            "    为指定群号签到\n"
            "  /一键打卡\n"
            "    签到 Bot 所在的所有群\n"
            "\n"
            "⏰ 定时任务\n"
            "  /添加打卡 <HH:MM>\n"
            "    添加每日定时签到（全部群）\n"
            "    示例：/添加打卡 09:00\n"
            "  /查看打卡\n"
            "    查看所有定时任务\n"
            "  /删除打卡 <HH:MM>\n"
            "    删除指定时间的任务\n"
            "  /删除打卡 all\n"
            "    删除全部定时任务\n"
            "\n"
            "📊 /打卡统计 | /打卡帮助\n"
            "\n"
            "🛡️ 仅管理员可用 | 通过 set_group_sign API 签到"
        )

    # ═══════════════════════════════════════════════════════════════
    #  辅助方法
    # ═══════════════════════════════════════════════════════════════

    def _get_current_group_id(self, event: AstrMessageEvent) -> Optional[str]:
        try:
            msg_obj = event.message_obj
            if hasattr(msg_obj, "group_id") and msg_obj.group_id:
                return str(msg_obj.group_id)
        except Exception:
            pass
        return None

    def _validate_time(self, time_str: str) -> bool:
        try:
            parts = time_str.split(":")
            if len(parts) != 2:
                return False
            h, m = int(parts[0]), int(parts[1])
            return 0 <= h <= 23 and 0 <= m <= 59
        except (ValueError, IndexError):
            return False

    async def _notify_admin(self, message: str):
        try:
            if self.admin_qq:
                umo = f"aiocqhttp:FriendMessage:{self.admin_qq}"
                chain = MessageChain().message(f"[签到通知]\n{message}")
                await self.context.send_message(umo, chain)
        except Exception as e:
            logger.debug(f"通知管理员失败: {e}")

    async def _send_daily_report(self, date: str):
        try:
            daily = self.stats.get("daily", {}).get(date, {})
            groups = daily.get("groups", {})
            if not groups:
                return
            total = len(groups)
            success = sum(1 for g in groups.values() if g.get("success"))
            report = (
                f"📰 每日签到报告 ({date})\n"
                f"{'━' * 28}\n"
                f"总计：{total} 个群 | ✅{success} ❌{total - success}\n"
                f"成功率：{(success / total * 100):.1f}%"
            )
            await self._notify_admin(report)
        except Exception as e:
            logger.debug(f"发送每日报告失败: {e}")

    def _record_stats(self, date: str, group_id: str, success: bool, time_str: str, source: str):
        self.stats["total_checkins"] = self.stats.get("total_checkins", 0) + 1
        if success:
            self.stats["total_success"] = self.stats.get("total_success", 0) + 1
        else:
            self.stats["total_failed"] = self.stats.get("total_failed", 0) + 1

        if "daily" not in self.stats:
            self.stats["daily"] = {}
        if date not in self.stats["daily"]:
            self.stats["daily"][date] = {"groups": {}}

        self.stats["daily"][date]["groups"][group_id] = {
            "success": success,
            "time": time_str,
            "source": source,
        }

    # ═══════════════════════════════════════════════════════════════
    #  数据持久化
    # ═══════════════════════════════════════════════════════════════

    def _load_json(self, path: Path, default: Any) -> Any:
        if path.exists():
            try:
                return json.loads(path.read_text(encoding="utf-8"))
            except Exception as e:
                logger.warning(f"加载 {path.name} 失败: {e}")
        return default

    def _save_json(self, path: Path, data: Any):
        try:
            path.write_text(json.dumps(data, ensure_ascii=False, indent=2), encoding="utf-8")
        except Exception as e:
            logger.warning(f"保存 {path.name} 失败: {e}")

    def _save_all(self):
        self._save_json(self.tasks_file, self.tasks)
        self._save_json(self.stats_file, self.stats)
        self._save_json(self.dedup_file, self.dedup)
