def pytest_terminal_summary(terminalreporter):
    """Show the error behind each retry, which pytest leaves out when a retry passes."""
    retried = terminalreporter.stats.get("rerun", [])
    if not retried:
        return

    terminalreporter.section("errors behind retries")
    for report in retried:
        crash = getattr(report.longrepr, "reprcrash", None)
        error = (
            f"{crash.path}:{crash.lineno}: {crash.message}"
            if crash
            else report.longreprtext
        )
        terminalreporter.write_line(f"{report.nodeid}: {error}")
