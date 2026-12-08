"""End-to-end SLA checks backed by the deterministic acceptance harness."""

import unittest

from bmc_reconciler.acceptance import (
    FALSE_RATE_LIMIT,
    LATENCY_LIMIT_SECONDS,
    main as acceptance_main,
    run_acceptance,
    run_memory_stress,
)


class TestAcceptanceBenchmark(unittest.TestCase):
    def test_standard_scenario_meets_all_sla_gates(self):
        report = run_acceptance(nodes=24, duration=480.0, seed=69618,
                                run_memory=False)
        strict = report.strict["sla"]

        self.assertEqual(strict["critical_misses"], 0,
                         "critical overheat misses must be zero: %s"
                         % report.strict["critical_checks"])
        self.assertLessEqual(strict["max_critical_latency_seconds"],
                             LATENCY_LIMIT_SECONDS)
        self.assertLess(strict["false_action_rate"], FALSE_RATE_LIMIT,
                       "false protection rate %.4f exceeds %.4f"
                       % (strict["false_action_rate"], FALSE_RATE_LIMIT))
        self.assertEqual(strict["spike_offending_messages"], 0)
        self.assertEqual(strict["fault_offending_messages"], 0)
        self.assertEqual(strict["unjustified_triggers"], 0)
        self.assertLessEqual(strict["control_messages"],
                             strict["control_message_budget"])
        self.assertGreaterEqual(strict["coalesced_groups"], 1)
        self.assertTrue(report.strict["ok"])
        # Auto clock-alignment path must preserve coverage and suppression.
        self.assertEqual(report.auto["sla"]["coverage_misses"], 0)
        self.assertEqual(report.auto["sla"]["spike_offending_messages"], 0)
        self.assertTrue(report.ok)

    def test_memory_and_state_budget_under_fan_out(self):
        memory = run_memory_stress(nodes=40, duration=120.0, seed=42)
        self.assertGreater(memory["streamed_events"], 9000)
        self.assertLess(memory["peak_traced_bytes"], 96 * 1024 * 1024)
        # State grows with tracked entities/windows, never with event count.
        self.assertLess(memory["retained_state_records"], 6000)
        self.assertEqual(memory["control_messages"], 0)

    def test_acceptance_cli_quick_passes_strict(self):
        return_code = acceptance_main(["--quick", "--no-memory", "--strict"])
        self.assertEqual(return_code, 0)

    def test_scenario_is_deterministic(self):
        first = run_acceptance(nodes=8, duration=480.0, seed=7,
                               run_memory=False)
        second = run_acceptance(nodes=8, duration=480.0, seed=7,
                                run_memory=False)
        self.assertEqual(
            first.strict["sla"]["control_messages"],
            second.strict["sla"]["control_messages"])
        self.assertEqual(
            first.scenario.events.__len__(),
            second.scenario.events.__len__())


if __name__ == "__main__":
    unittest.main(verbosity=2)
