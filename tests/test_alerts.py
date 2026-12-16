"""Tests for the alert rules, cooldown and webhook formatting."""

import pytest

from meshconsole.alerts import (
    AlertManager,
    format_webhook_payload,
    valid_webhook_url,
    webhook_kind,
)


class Clock:
    def __init__(self):
        self.now = 1_800_000_000.0

    def __call__(self):
        return self.now


class Sender:
    def __init__(self, fail=False):
        self.calls = []
        self.fail = fail

    def __call__(self, url, payload, timeout=8.0):
        self.calls.append((url, payload))
        if self.fail:
            raise RuntimeError("unreachable")


def manager(**settings):
    clock, sender = Clock(), Sender()
    base = {'enabled': True}
    base.update(settings)
    return AlertManager(base, sender=sender, clock=clock), clock, sender


def text_packet(text, to_id='channel:Public', from_id='!aabbccdd'):
    return {'port_name': 'TEXT_MESSAGE_APP', 'message': text, 'to_id': to_id,
            'from_id': from_id, 'from_name': 'Alice'}


def test_disabled_manager_does_nothing():
    m = AlertManager({'enabled': False, 'keywords': ['mayday']}, sender=Sender())
    m.on_packet(text_packet('MAYDAY'))
    m.on_backend_state('dev', False)
    m.tick()
    assert m.get_events() == []


def test_keyword_alert_on_channel_message_only():
    m, clock, sender = manager(keywords=['Mayday'])
    m.on_packet(text_packet('all quiet'))
    m.on_packet(text_packet('mayday', to_id='!11223344'))      # a DM: never inspected
    assert m.get_events() == []
    m.on_packet(text_packet('MAYDAY at the summit'))
    events = m.get_events()
    assert len(events) == 1
    e = events[0]
    assert e['kind'] == 'keyword' and e['severity'] == 'warning'
    assert e['node_id'] == '!aabbccdd'
    assert set(e) >= {'ts', 'kind', 'severity', 'title', 'detail', 'node_id'}
    assert 'Alice' in e['detail']


def test_cooldown_suppresses_repeats_then_expires():
    m, clock, sender = manager(keywords=['help'], cooldown_minutes=30)
    m.on_packet(text_packet('help'))
    m.on_packet(text_packet('help again'))
    assert len(m.get_events()) == 1
    clock.now += 31 * 60
    m.on_packet(text_packet('help once more'))
    assert len(m.get_events()) == 2


def test_battery_alert_threshold_and_external_power():
    m, clock, sender = manager(battery_below=20)
    m.on_packet({'from_id': '!1', 'battery_level': 55})
    m.on_packet({'from_id': '!1', 'battery_level': 101})     # externally powered
    m.on_packet({'from_id': '!1', 'battery_level': None})
    assert m.get_events() == []
    m.on_packet({'from_id': '!1', 'battery_level': 12})
    m.on_packet({'from_id': '!1', 'battery_level': 11})      # cooldown
    m.on_packet({'from_id': '!2', 'battery_level': 5})       # different node
    assert [e['node_id'] for e in m.get_events()] == ['!2', '!1']


def test_watched_node_offline_and_back_online():
    m, clock, sender = manager(node_offline_minutes=60, watch_nodes=['!aabbccdd'])
    m.on_packet({'from_id': '!aabbccdd'})
    clock.now += 59 * 60
    m.tick()
    assert m.get_events() == []
    clock.now += 2 * 60
    m.tick()
    m.tick()                                              # reported once only
    assert [e['kind'] for e in m.get_events()] == ['node_offline']
    m.on_packet({'from_id': '!aabbccdd'})
    assert [e['kind'] for e in m.get_events()] == ['node_online', 'node_offline']


def test_a_wall_clock_jump_does_not_fire_false_offline_alerts():
    # A Pi with no RTC boots on a stale time and NTP then steps it forward.
    # Silences are measured on the monotonic ticker, so the step is not mistaken
    # for every watched node going quiet.
    from datetime import datetime
    wall, mono, sender = Clock(), Clock(), Sender()
    m = AlertManager({'enabled': True, 'node_offline_minutes': 60, 'watch_nodes': ['!a', '!b']},
                     sender=sender, clock=wall, ticker=mono)
    m.on_packet({'from_id': '!a'})
    m.on_packet({'from_id': '!b'})
    wall.now += 3 * 3600                      # the wall clock jumps three hours; the ticker does not
    m.tick()
    assert m.get_events() == []               # no false 'node offline' burst
    mono.now += 61 * 60                       # a real silence still fires
    m.tick()
    assert sorted(e['node_id'] for e in m.get_events()) == ['!a', '!b']
    # the event's shown timestamp is the (stepped) wall clock, not the ticker
    assert m.get_events()[0]['ts'] == datetime.fromtimestamp(wall.now).isoformat(timespec='seconds')


def test_unheard_watched_node_is_measured_from_startup():
    m, clock, sender = manager(node_offline_minutes=10, watch_nodes=['mc:0123456789ab'])
    m.tick()
    assert m.get_events() == []
    clock.now += 11 * 60
    m.tick()
    assert m.get_events()[0]['node_id'] == 'mc:0123456789ab'


def test_device_disconnect_and_reconnect():
    m, clock, sender = manager()
    m.on_backend_state('meshcore:usb:/dev/x', False, 'Hilltop')
    m.on_backend_state('meshcore:usb:/dev/x', False, 'Hilltop')   # cooldown
    m.on_backend_state('meshcore:usb:/dev/x', True, 'Hilltop')
    kinds = [e['kind'] for e in m.get_events()]
    assert kinds == ['device_up', 'device_down']
    assert m.get_events()[1]['severity'] == 'critical'

    off, _, _ = manager(device_disconnect=False)
    off.on_backend_state('x', False)
    assert off.get_events() == []


def test_history_is_bounded_to_200():
    m, clock, sender = manager(battery_below=50, cooldown_minutes=0)
    for i in range(260):
        m.on_packet({'from_id': f'!{i:08x}', 'battery_level': 10})
    events = m.get_events()
    assert len(events) == 200
    assert events[0]['node_id'] == f'!{259:08x}'


def test_rules_never_raise_into_packet_path():
    m, clock, sender = manager(keywords=['x'], battery_below=20, watch_nodes=['!1'])
    m.on_packet({'port_name': 'TEXT_MESSAGE_APP', 'message': 5, 'to_id': None, 'from_id': None})
    m.on_packet({})


def test_webhook_delivery_in_background_and_failure_is_contained():
    m, clock, sender = manager(keywords=['sos'], webhook_url='https://example.org/hook')
    m.on_packet(text_packet('SOS'))
    m.flush()
    assert len(sender.calls) == 1
    url, payload = sender.calls[0]
    assert url == 'https://example.org/hook'
    assert payload['source'] == 'meshconsole' and payload['kind'] == 'keyword'

    bad = AlertManager({'enabled': True, 'keywords': ['sos'],
                        'webhook_url': 'https://example.org/hook'},
                       sender=Sender(fail=True), clock=Clock())
    bad.on_packet(text_packet('sos'))
    bad.flush()
    assert bad.delivery_failures == 1
    assert len(bad.get_events()) == 1          # still recorded locally


def test_config_never_exposes_webhook_url():
    m, _, _ = manager(webhook_url='https://discord.com/api/webhooks/1/secret-token')
    cfg = m.get_config()
    assert cfg['webhook_configured'] is True and cfg['webhook_type'] == 'discord'
    assert 'secret-token' not in repr(cfg)
    assert 'webhook_url' not in cfg


@pytest.mark.parametrize('url', ['file:///etc/passwd', 'ftp://host/x', 'javascript:alert(1)',
                                 'not a url', ''])
def test_non_http_webhooks_are_rejected(url):
    assert valid_webhook_url(url) is False
    m = AlertManager({'enabled': True, 'webhook_url': url}, sender=Sender())
    assert m.get_config()['webhook_configured'] is False


def test_webhook_kind_detection():
    assert webhook_kind('https://discord.com/api/webhooks/1/abc') == 'discord'
    assert webhook_kind('https://discordapp.com/api/webhooks/1/abc') == 'discord'
    assert webhook_kind('https://hooks.slack.com/services/T/B/x') == 'slack'
    assert webhook_kind('https://example.org/discord.com') == 'generic'
    assert webhook_kind('https://discord.com.evil.example/hook') == 'generic'


def test_payload_formats():
    event = {'ts': '2026-01-01T10:00:00', 'ts_utc': '2026-01-01T10:00:00Z',
             'kind': 'battery_low', 'severity': 'warning', 'title': 'Low battery: N',
             'detail': '@everyone 12%', 'node_id': '!1'}
    discord = format_webhook_payload(event, 'discord')
    assert discord['embeds'][0]['title'] == 'Low battery: N'
    assert discord['allowed_mentions'] == {'parse': []}
    slack = format_webhook_payload(event, 'slack')
    assert slack['text'].startswith('*Low battery: N*')
    generic = format_webhook_payload(event, 'generic')
    assert generic['node_id'] == '!1' and generic['severity'] == 'warning'
