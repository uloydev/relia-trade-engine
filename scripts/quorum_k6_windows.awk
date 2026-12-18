# Pinned k6 CSV: first three fields are generated scalar columns. Ignore all tags.
BEGIN { FS = ","; CONVFMT = "%.17g" }
function invalid() { bad = 1; exit 65 }
NR == 1 {
    if ($1 != "metric_name" || $2 != "timestamp" || $3 != "metric_value") invalid()
    next
}
/^qualification_scenario_start_ms,/ {
    if ($3 !~ /^[0-9]+\.0+$/ || length($3) != 20 || (start && start != $3 + 0)) invalid()
    start = $3 + 0
    next
}
/^(issued_requests|measured_responses|dropped_iterations),/ {
    if ($2 !~ /^[0-9]+$/ || length($2) != 13 || $3 !~ /^1\.000000$/) invalid()
    i = ($1 == "issued_requests" ? 1 : ($1 == "measured_responses" ? 2 : 3))
    t = $2 + 0
    if (!first[i] || t < first[i]) first[i] = t
    if (t > last[i]) last[i] = t
    b = int(t / 250)
    if (!(b in bins) && ++size > 512) invalid()
    bins[b] = 1; count[b,i]++
    if (start) { if (t >= start + seconds * 1000) late[i]++ }
    # Executor drops can arrive before a VU's first gauge sample. Count by ms,
    # not arrival order; fail if the gauge stays missing and storage hits its cap.
    else {
        key = t SUBSEP i
        if (!(key in pending) && ++pending_size > 4096) invalid()
        pending[key]++
    }
}
END {
    if (bad || !start || !size) exit 65
    for (key in pending) {
        split(key, parts, SUBSEP)
        if (parts[1] + 0 >= start + seconds * 1000) late[parts[2]] += pending[key]
    }
    printf "WINDOWS {\"scenario_start_unix_ms\":%.0f,\"buckets\":{", start
    sep = ""
    for (b in bins) {
        printf "%s\"%.0f\":[%d,%d,%d]", sep, b, count[b,1], count[b,2], count[b,3]
        sep = ","
    }
    printf "},\"first_unix_ms\":[%s,%s,%s],", stamp(first[1]), stamp(first[2]), stamp(first[3])
    printf "\"last_unix_ms\":[%s,%s,%s],", stamp(last[1]), stamp(last[2]), stamp(last[3])
    printf "\"at_or_after_end\":[%d,%d,%d]}\n", late[1], late[2], late[3]
}
function stamp(t) { return t ? sprintf("%.0f", t) : "null" }
