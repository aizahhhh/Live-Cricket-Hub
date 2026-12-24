// Made-up data that speaks the same message format as the real server (see README).
window.startDemo = function (emit) {
  const iso = (minsAgo = 0) => new Date(Date.now() - minsAgo * 60000).toISOString();
  let seed = 7;
  const rand = () => (seed = (seed * 16807) % 2147483647) / 2147483647;
  const rate = (r, b) => b ? +(r / b * 6).toFixed(2) : 0;

  function ball(prev, innings, batting) {
    const x = rand();
    const out = x < 0.045;
    const add = out ? 0 : x < .34 ? 0 : x < .70 ? 1 : x < .79 ? 2 : x < .90 ? 4 : x < .95 ? 6 : 1;
    const b = prev.legal_balls + 1, runs = prev.runs + add;
    return { innings, batting, legal_balls: b, runs, wickets: prev.wickets + (out ? 1 : 0),
             run_rate: rate(runs, b), observed_at: iso() };
  }
  function innings(n, batting, balls, stop) {
    const list = []; let p = { legal_balls: 0, runs: 0, wickets: 0 };
    while (p.legal_balls < balls && p.wickets < 10 && !(stop && p.runs >= stop)) list.push(p = ball(p, n, batting));
    return list;
  }

  const first = innings(1, "England", 120);
  const target = first.at(-1).runs + 1;
  const chaseStart = innings(2, "Pakistan", 74);
  const live = { match_id: "demo-1", name: "Pakistan v England, T20", team_a: "Pakistan", team_b: "England",
    venue: "Gaddafi Stadium, Lahore", status: "live", max_overs: 20, last_updated: iso(),
    score_updates: [...first, ...chaseStart] };
  const stalled = { match_id: "demo-2", name: "Australia v India, ODI", team_a: "Australia", team_b: "India",
    venue: "Melbourne Cricket Ground", status: "live", max_overs: 50, last_updated: iso(17),
    score_updates: innings(1, "Australia", 163) };
  const s1 = innings(1, "New Zealand", 120);
  const s2 = innings(2, "South Africa", 120, s1.at(-1).runs + 1);
  const won = s2.at(-1).runs > s1.at(-1).runs;
  const done = { match_id: "demo-3", name: "New Zealand v South Africa, T20", team_a: "New Zealand", team_b: "South Africa",
    venue: "Eden Park, Auckland", status: won ? `South Africa won by ${10 - s2.at(-1).wickets} wkts`
      : s2.at(-1).runs === s1.at(-1).runs ? "Match tied" : `New Zealand won by ${s1.at(-1).runs - s2.at(-1).runs} runs`,
    max_overs: 20, last_updated: iso(40), score_updates: [...s1, ...s2] };

  const row = (date, team_a, team_b, venue, winner) => ({ date, team_a, team_b, venue, winner });
  emit({ type: "snapshot", matches: [live, stalled, done], results: [
    row("2026-10-20", "Pakistan", "England", "Lahore", "Pakistan"),
    row("2026-10-18", "India", "Australia", "Mumbai", "Australia"),
    row("2026-10-12", "South Africa", "New Zealand", "Cape Town", "South Africa"),
    row("2026-10-05", "Sri Lanka", "Bangladesh", "Colombo", "Sri Lanka"),
    row("2026-09-28", "West Indies", "Afghanistan", "Bridgetown", "Afghanistan"),
    row("2026-09-21", "Pakistan", "New Zealand", "Karachi", "Pakistan")
  ]});

  let paused = false;
  const timer = setInterval(() => {
    if (paused) return;
    const last = live.score_updates.at(-1);
    const next = ball(last, 2, "Pakistan");
    live.score_updates.push(next);
    live.last_updated = next.observed_at;
    if (next.runs >= target) live.status = `Pakistan won by ${10 - next.wickets} wkts`;
    else if (next.wickets >= 10 || next.legal_balls >= 120)
      live.status = next.runs === target - 1 ? "Match tied" : `England won by ${target - 1 - next.runs} runs`;
    emit({ type: "match", match: live });
    if (live.status !== "live") clearInterval(timer);
  }, 2200);

  return { toggle: () => (paused = !paused) };
};
