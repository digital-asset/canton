import resource_usage_report as r


def test_notice_gives_exact_peak_and_cpu():
    msg = "peak_ram_gib=5.00 ram_limit_gib=30.0 avg_cpu=1.25 cpu_limit=8.0 throttled_pct=null seconds=600"
    parsed = r.parse_annotation("job-resource-summary", msg, 8, 30)
    assert parsed == {
        "peak_ram_gib": 5.0,
        "avg_cpu": 1.25,
        "cpu_seconds": None,
        "throttled_pct": None,
    }


def test_idle_annotation_derives_peak_from_class_size():
    msg = 'Over-provisioned for job "test" (idle at peak: 6043.6m CPU, 25.97 GiB RAM): peak'
    parsed = r.parse_annotation("", msg, 8, 30)
    assert round(parsed["peak_ram_gib"], 2) == 4.03
    assert round(parsed["peak_cpu"], 1) == 2.0


def test_unrelated_annotation_is_ignored():
    assert r.parse_annotation("lint", "Process completed with exit code 1.", 8, 30) is None


def test_suggestion_keeps_headroom_so_a_peak_near_the_limit_gets_the_next_class():
    # 4.4 GiB peak * 1.5 = 6.6 fits the 7 GiB class, 5 GiB * 1.5 = 7.5 does not.
    assert r.suggest_class(4.4, 0.5) == "02cpu-007gb"
    assert r.suggest_class(5.0, 0.5) == "04cpu-015gb"


def test_suggestion_grows_with_cpu_when_ram_is_small():
    assert r.suggest_class(1.0, 2.0) == "08cpu-030gb"


def test_matrix_shards_are_one_row_per_job_and_class():
    samples = [
        (r.base_name("Test (1/3)"), "0.56usd-08cpu-030gb", 4.0, 1.0, None, None),
        (r.base_name("Test (2/3)"), "0.56usd-08cpu-030gb", 6.0, None, 2.0, None),
    ]
    rows = r.aggregate(samples)
    assert len(rows) == 1
    assert rows[0]["ram_max"] == 6.0
    assert rows[0]["avg_cpu_max"] == 1.0
    assert rows[0]["peak_cpu_max"] == 2.0
    assert rows[0]["runs"] == 2


def test_table_marks_unknown_cpu():
    rows = r.aggregate([("Job", "0.14usd-02cpu-007gb", 1.0, None, None, None)])
    assert "| Job | 0.14usd-02cpu-007gb | 1 | 1.0 | 1.0 | - | - | - |" in r.format_table(rows)


def test_unknown_cpu_is_flagged_in_the_suggestion_instead_of_assumed_zero():
    assert r.suggest_class(1.0, None).endswith("(CPU unknown)")


def test_average_cpu_gets_more_headroom_than_a_measured_peak():
    # An average of 1.5 hides bursts, so it needs 4.5 CPU. A measured peak of 1.5 needs only 1.9.
    assert r.suggest_class(1.0, 1.5) == "08cpu-030gb"
    assert r.suggest_class(1.0, None, 1.5) == "02cpu-007gb"


def test_a_throttled_job_keeps_its_class_whatever_its_average_cpu_says():
    assert r.suggest_class(1.0, 0.2, None, 12.0) == "keep class (CPU throttled)"


def test_an_unthrottled_job_never_needs_more_cpu_than_its_class_has():
    # Average 3.0 CPU times 3.0 headroom is 9, but the job ran on 8 CPUs without throttling.
    assert r.suggest_class(11.8, 3.0, None, 0.0, 8) == "08cpu-030gb"
    assert r.suggest_class(11.8, 3.0, None, None, None) == "16cpu-060gb"


def test_average_cpu_uses_the_job_duration_and_not_the_pod_lifetime():
    # 120 CPU seconds in a 60 s job is 2 CPUs. The pod lived 600 s, so its own average says 0.2.
    job = {"started_at": "2026-12-18T10:00:00Z", "completed_at": "2026-12-18T10:01:00Z"}
    parsed = {"cpu_seconds": 120.0, "avg_cpu": 0.2}
    assert r._average_cpu(parsed, job) == 2.0
    assert r._average_cpu({"avg_cpu": 0.2}, job) == 0.2


def test_failed_jobs_without_data_stay_visible_so_a_killed_big_job_is_not_hidden():
    rows = r.no_data_rows([("Test", "0.14usd-02cpu-007gb"), ("Test", "0.14usd-02cpu-007gb")])
    assert rows[0]["runs"] == 2
    assert rows[0]["suggested"] == "keep class (no data)"
    table = r.format_table(rows)
    assert (
        "| Test (failed or killed, no data) | 0.14usd-02cpu-007gb | 2 | - | - | - | - | - |"
        in table
    )
