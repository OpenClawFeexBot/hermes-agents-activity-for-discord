"""Native Hermes activity plugin. No listeners, publishers, or state at import time."""

import json


def register(ctx):
    from agent.secret_scope import get_secret
    from gateway.session_context import get_session_env
    from hermes_cli.plugins import VALID_HOOKS
    from hermes_constants import hermes_home_key

    from .activity.collector import Collector, ActivitySampler

    home = hermes_home_key()

    def count_processes(key):
        from gateway.session_context import scoped_session_key
        # The public tool joins by the canonical session key, including child-owned
        # processes. Scope BEFORE dispatch: output transforms must not see peers.
        with scoped_session_key(key):
            result = ctx.dispatch_tool('process_manage', {'action': 'list'})
        if isinstance(result, str):
            result = json.loads(result)
        if not isinstance(result, dict) or 'error' in result or not isinstance(result.get('processes'), list):
            return None
        rows = result['processes']
        if any(p['session_key'] != key or p['status'] not in ('running', 'exited') for p in rows):
            return None
        return sum(p['status'] == 'running' for p in rows)

    reader = getattr(ctx, 'session_activity_counts', None)
    if callable(reader):
        sampler = ActivitySampler(lambda key: reader(session_key=key))
    else:
        sampler = ActivitySampler(count_processes)
    ctx.on_unload(sampler.close)
    collector = Collector(sampler.counts, authoritative=callable(reader),
        main={'pre_llm_call', 'on_session_end'} <= VALID_HOOKS,
        inputs={'on_human_input_request', 'on_human_input_resolved'} <= VALID_HOOKS)

    def admitted(session_key, platform, source, **_):
        # Admission is not evidence that a model turn actually started.
        if platform == 'discord' and source.get('chat_type') != 'dm':
            collector.route(session_key, source.get('scope_id') or source.get('guild_id'), source.get('thread_id'))

    def turn(session_id, turn_id, platform='', parent_session_id='', **_):
        if (parent_session_id or platform != 'discord' or get_session_env('HERMES_SESSION_PLATFORM') != 'discord'
                or get_session_env('HERMES_SESSION_ID') != session_id or get_session_env('HERMES_SESSION_CHAT_TYPE') == 'dm'):
            return
        collector.start(session_id, turn_id, get_session_env('HERMES_SESSION_KEY'),
                        get_session_env('HERMES_SESSION_SCOPE_ID'), get_session_env('HERMES_SESSION_THREAD_ID'))

    def deleted(session_id, deleted_ids=(), **_):
        for sid in deleted_ids or (session_id,):
            collector.finalize(sid)

    def reset(old_session_id='', **_):
        collector.finalize(old_session_id)

    def local(callback):
        def observer(**payload):
            if hermes_home_key() == home:
                callback(**payload)
        return observer

    for hook, callback in {
        'post_gateway_admission': admitted, 'pre_llm_call': turn, 'on_session_end': collector.end,
        'subagent_start': collector.child_start, 'subagent_stop': collector.child_stop,
        'on_human_input_request': collector.request, 'on_human_input_resolved': collector.resolved,
        'agent_loop_stopped': collector.interrupt, 'on_session_finalize': collector.finalize,
        'post_compaction': collector.compacted, 'on_session_reset': reset, 'on_session_delete': deleted,
    }.items():
        if hook in VALID_HOOKS:
            ctx.register_hook(hook, local(callback))
    ctx.on_unload(collector.close)

    def get_rows():
        return collector.get_rows() if hermes_home_key() == home else []

    def factory(app, adapter):
        if hermes_home_key() != home:
            return
        from .activity.transport import mount
        token = get_secret('DISCORD_ACTIVITY_TOKEN')
        allowed_origins = ctx.get_config('allowed_origins', [])
        mount(app, get_rows, token, allowed_origins if isinstance(allowed_origins, list) else [])

    ctx.register_platform_handler('api_server', factory)
