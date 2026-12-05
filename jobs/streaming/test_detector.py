"""Test logic phát hiện sự kiện bằng dữ liệu dựng sẵn (không cần Spark session).

    docker compose exec spark-client python3 /opt/jobs/streaming/test_detector.py
"""
import os
import sys

import pandas as pd

sys.path.insert(0, os.path.dirname(os.path.abspath(__file__)))
import stream_process as sp  # noqa: E402

T0 = 1656979200000  # 2022-07-05 00:00 UTC = 07:00 giờ VN
LAT0, LON0 = 10.80, 106.70
KEY = 1


class FakeState:
    def __init__(self):
        self.exists, self.hasTimedOut, self._v = False, False, None

    @property
    def get(self):
        return self._v

    def update(self, v):
        self.exists, self._v = True, v

    def remove(self):
        self.exists, self._v = False, None

    def setTimeoutTimestamp(self, ms):
        pass

    def getCurrentWatermarkMs(self):
        return 0


def track(segments, start=T0, limit=80.0):
    """segments: (v_di_chuyen, số điểm, giây/điểm[, v_báo_về]). Vị trí dịch đúng theo v_di_chuyen."""
    rows, t, lat = [], start, LAT0
    for seg in segments:
        v, n, dt = seg[:3]
        rep = seg[3] if len(seg) > 3 else v
        for _ in range(n):
            t += dt * 1000
            lat += v * dt / 3600 / 111.2
            rows.append((t, lat, LON0, float(rep), float(limit)))
    return pd.DataFrame(rows, columns=["gps_ms", "lat", "lon", "speed", "limit"])


def run(pdf, places=None, **over):
    old = sys.argv
    sys.argv = ["test"]
    a = sp.parse_args()
    sys.argv = old
    for k, v in over.items():
        setattr(a, k, v)
    det = sp.make_detector(a, places)
    out = pd.concat(list(det((KEY,), iter([pdf]), FakeState())), ignore_index=True)
    return [(r.event_type, r.phase, r.severity, r.reason, r.speed_limit) for r in out.itertuples()]


def only(evs, etype):
    return [e[:4] for e in evs if e[0] == etype]


CASES = []


def case(fn):
    CASES.append(fn)
    return fn


@case
def speeding_basic():
    # 88 km/h (> 80 + 5), 7 điểm x 10 s -> 1 cảnh báo, mức low (vượt 8 km/h)
    evs = only(run(track([(50, 5, 10), (88, 7, 10), (50, 3, 10)])), "speeding")
    assert evs == [("speeding", "alert", "low", None), ("speeding", "closed", "low", None)], evs


@case
def speeding_dip_not_split():
    # 1 điểm 78 km/h giữa đợt 95 km/h: vẫn chỉ 1 sự kiện
    evs = only(run(track([(50, 3, 10), (95, 4, 10), (78, 1, 10), (95, 4, 10), (50, 3, 10)])), "speeding")
    assert [e[1] for e in evs] == ["alert", "closed"], evs


@case
def speeding_exit_needs_n_points():
    # với --speeding-exit-n 1 thì điểm 78 cắt đợt -> 2 sự kiện
    evs = only(run(track([(50, 3, 10), (95, 4, 10), (78, 1, 10), (95, 4, 10), (50, 3, 10)]),
                   speeding_exit_n=1), "speeding")
    assert [e[1] for e in evs] == ["alert", "closed", "alert", "closed"], evs


@case
def speeding_noise_spike_ignored():
    # xe chạy 50 km/h nhưng báo về 130 km/h ở vài điểm lẻ -> không phải vượt tốc
    evs = only(run(track([(50, 5, 10), (50, 1, 10, 130), (50, 2, 10), (50, 1, 10, 130), (50, 5, 10)])),
               "speeding")
    assert evs == [], evs


@case
def speeding_noise_check_off():
    evs = only(run(track([(50, 3, 10)] + [(50, 1, 10, 130)] * 5 + [(50, 3, 10)]), speed_check_kmh=0),
               "speeding")
    assert [e[1] for e in evs] == ["alert", "closed"], evs


@case
def speeding_per_point_limit():
    # đường giới hạn 50: chạy 62 km/h là vượt (mức medium, vượt 12 km/h)
    evs = run(track([(40, 3, 10), (62, 7, 10), (40, 3, 10)], limit=50.0))
    sp_evs = [e for e in evs if e[0] == "speeding"]
    assert [(e[1], e[2], e[4]) for e in sp_evs] == [("alert", "medium", 50.0), ("closed", "medium", 50.0)], sp_evs


def stop_track(minutes, start=T0):
    return track([(40, 3, 10), (0, minutes, 60), (40, 3, 10)], start=start)


def stop_location(pdf):
    s = pdf[pdf["speed"] == 0].iloc[0]
    return s["lat"], s["lon"]


@case
def stop_long_escalates_realtime():
    evs = only(run(stop_track(130)), "stop")
    assert evs == [("stop", "alert", "normal", "no_reference"),
                   ("stop", "escalate", "long", "no_reference,over_long_stop"),
                   ("stop", "closed", "long", "no_reference")], evs


@case
def stop_short_not_reported():
    assert only(run(stop_track(10)), "stop") == []


@case
def stop_unknown_place_is_anomalous():
    places = {"veh": {}, "pub": {}, "res": 9}
    evs = only(run(stop_track(20), places), "stop")
    assert evs == [("stop", "alert", "anomalous", "unknown_place"),
                   ("stop", "closed", "anomalous", "unknown_place")], evs


@case
def stop_unknown_place_at_night():
    places = {"veh": {}, "pub": {}, "res": 9}
    evs = only(run(stop_track(20, start=T0 + 16 * 3600000), places), "stop")  # 23:00 giờ VN
    assert evs[0] == ("stop", "alert", "anomalous", "unknown_place,night"), evs


@case
def stop_vehicle_place_uses_usual_duration():
    pdf = stop_track(130)
    lat, lon = stop_location(pdf)
    places = {"veh": {KEY: [(lat, lon, 0.2, 300 * 60000)]}, "pub": {}, "res": 9}
    evs = only(run(pdf, places), "stop")
    # đỗ 130 phút ở bãi quen (thường đỗ tới 300 phút) -> không nâng cấp
    assert evs == [("stop", "alert", "normal", "vehicle_place"),
                   ("stop", "closed", "normal", "vehicle_place")], evs


@case
def stop_vehicle_place_over_usual_duration():
    pdf = stop_track(200)
    lat, lon = stop_location(pdf)
    places = {"veh": {KEY: [(lat, lon, 0.2, 180 * 60000)]}, "pub": {}, "res": 9}
    evs = only(run(pdf, places), "stop")
    assert evs[1] == ("stop", "escalate", "long", "vehicle_place,over_usual_duration"), evs


@case
def stop_public_place():
    import h3
    pdf = stop_track(30)
    lat, lon = stop_location(pdf)
    places = {"veh": {}, "pub": {h3.latlng_to_cell(lat, lon, 9): 60 * 60000}, "res": 9}
    evs = only(run(pdf, places), "stop")
    assert evs[0] == ("stop", "alert", "normal", "public_place"), evs


def main():
    failed = 0
    for fn in CASES:
        try:
            fn()
            print(f"PASS  {fn.__name__}")
        except AssertionError as e:
            failed += 1
            print(f"FAIL  {fn.__name__}: {e}")
    print(f"\n{len(CASES) - failed}/{len(CASES)} ca đạt")
    sys.exit(1 if failed else 0)


if __name__ == "__main__":
    main()
