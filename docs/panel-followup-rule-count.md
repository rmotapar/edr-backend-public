# Follow-up: rule-count scaling and correlation-key indexing

*follow-up to our panel discussion on how rules are evaluated*

Thank you again for the discussion. One exchange stayed with me — the question about
whether the engine checks every rule against every event, and your point about matching
correlation keys. I want to close that loop properly, because
my answer in the room was incomplete.

## 1. The assumption I should have stated

The design evaluates events against all rules in a single fused pass, and I sized it
assuming a ruleset in the tens to low hundreds of rules. I never said that number out
loud, and I should have — the right first move was to ask how large the ruleset is.
At thousands of rules, "check each rule" against each event is not optimal, and the design
needs the two indexes below — the design included the first but not the second.

## 2. EventType-to-MatchingRules Map (what I described in the room)

Rules do not change during a run, so the job builds this lookup once at startup:

```
event_type → the rules that can start or advance on this event_type
```

An incoming `ProcessCreate` event only touches the rules that mention `ProcessCreate`.
Cost per event becomes "rules that care about this event," not "all rules."

## 3. The correlation-key map (what you were hinting at)

The above map narrows the rules, but a scan remains: for each candidate rule, the
engine still walks the open partial matches one by one.

Maintaining a correlation-keys map structure removes the walk. When a rule step requires the next event to
carry the **same correlation value** as an earlier one (same `process_id`, same file
hash), the waiting partial already knows the exact value it needs. So partials can be
stored in a hash map keyed by that value:

```
waiting[(next_event_type, key_field = value)] → [partials that can advance]
```

An event arrives, the engine extracts its key fields, does one lookup in the map, and gets
back exactly the partials that can move — across **all** rules at once. Nothing else
is even looked at. Per-event cost stops depending on rule count or partial count.
The per-event-type list of "which fields to extract as keys" is compiled
from the ruleset at startup, alongside the event-type map.


Thanks again for the pointer.
