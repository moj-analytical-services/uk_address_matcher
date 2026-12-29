# How matching works

The matcher compares each **input** address with the **canonical** addresses
in your reference data.
**The first stage to find a match wins.** Follow the arrows down while
the input is unresolved. A match at any stage takes the exit on the right.

By default, the matcher tries Exact match, then Splink. If neither finds
a match, the input stays in the results as **unmatched**. Select a stage
to see how it works.

<div class="match-flow" role="group" aria-label="Matching stages in order">
  <div class="flow-key">
    <span>On by default</span>
    <span class="optional">Optional</span>
    <label><input type="checkbox" aria-controls="match-route"> Default only</label>
  </div>
  <div id="match-route">
    <div class="flow-stages">
      <a href="#exact-match">Exact match</a>
      <a class="optional" href="#peeled-address">Peeled address</a>
      <a class="optional" href="#unique-trigram">Unique trigram</a>
      <a class="probabilistic" href="#probabilistic-matching-with-splink">Splink</a>
    </div>
    <div class="matched"><strong>Matched</strong>Canonical address found</div>
    <div class="unmatched"><strong>Unmatched</strong>No canonical address</div>
  </div>
</div>

## Deterministic stages

These stages use rules. A match must identify **one property**. Several
canonical addresses can describe the same property. If two different
properties fit, the input moves on to the next stage.

### Exact match

By default, the postcodes must match and the cleaned addresses must be
identical once spaces are removed.

| | Address | Postcode |
|---|---|---|
| Input | `10 DOWNINGSTREET` | `SW1A 2AA` |
| Canonical | `10 DOWNING STREET` | `SW1A 2AA` |

Both become `10DOWNINGSTREET` at `SW1A 2AA`. A different house number
or postcode would rule out this match.

### Peeled address

The postcodes must still match by default. If one address includes extra
place names, the matcher peels words off **the end** of either address and
compares what remains. Yellow shows what comes off at each pass.

**First pass · Remove known place names**

| Input | Canonical |
|---|---|
| `10 DOWNING STREET` | <code>10 DOWNING STREET <mark><s>LONDON</s></mark></code> |

The matcher recognises `LONDON` at the end of the canonical address.
Peeling it off leaves `10 DOWNING STREET` on both sides, so the matcher
stops here.

**Second pass · Find the longest shared beginning**

What if the list misses a place name? Here are both passes on the same
pair of example records for Craig Goch Dam in Wales.

| Pass | Input | Canonical |
|---|---|---|
| 1 | `CRAIG GOCH DAM` | <code>CRAIG GOCH DAM ELAN VALLEY RHAYADER <mark><s>POWYS</s></mark></code> |
| 2 | `CRAIG GOCH DAM` | <code>CRAIG GOCH DAM <mark><s>ELAN VALLEY RHAYADER</s></mark></code> |

The first pass removes `POWYS`, but the addresses still differ. The second
tries leaving off words from the end to find the longest stretch that
matches **from the start, with no gaps**. Peeling off `ELAN VALLEY RHAYADER`
leaves `CRAIG GOCH DAM`. If that identifies just one property in the
postcode, the matcher accepts it.

The matcher cannot peel off `FLAT 2` to make an address fit.

### Unique trigram

A **trigram** is three consecutive words or numbers. The **first three**
must match exactly after cleaning. The **first word or number** must also
identify just one property in the postcode.
The matcher checks for it anywhere in the canonical addresses.

| Input | Canonical |
|---|---|
| <code><mark>10 DOWNING STREET</mark> LONDON</code> | <code><mark>10 DOWNING STREET</mark> WESTMINSTER LONDON</code> |

Here only one property uses `10`. The opening matches, and `LONDON` still
comes after it. The extra word `WESTMINSTER` can sit between them.

**When would the matcher pass this on?**

- **Different opening.** If the canonical address were `10 LOWER DOWNING STREET LONDON`,
  the shared ending `DOWNING STREET LONDON` would still be unique, but the
  first three words would differ.
- **Shared number.** If another property in the postcode were `FLAT 10 OTHER ROAD`,
  the number `10` would no longer identify one property.

Both addresses need at least four words, counting numbers. Every word in
the shorter address must appear in order in the longer one. Numbers and
flat or unit details must agree, and other distinctive words or phrases
must point to the same property.

---

## Probabilistic matching with Splink

If no deterministic rule finds a match, the input moves to the
**Splink stage**. This stage scores how closely each candidate matches
the input. A house number and postcode can still point to the right
property even when the street name is misspelt.

The matcher works through **five steps**. It finds candidates (block),
scores each one, re-ranks the shortlist, checks the leader and reviews
the choice if needed.

Suppose the input is **`10 DOWNNG STREET`** at **`SW1A 2AA`**. The
`I` is missing from `DOWNING`. For this example, we’ve given the three
canonical addresses below the same postcode.

<div class="splink-steps" markdown="1">

=== "1. Block"

    **Which addresses get a score?**

    Blocking cuts down the number of comparisons. One rule looks for the
    same postcode and house number. Try it on these three addresses.

    <label class="block-demo"><input type="checkbox"> Apply the rule for <code>SW1A 2AA</code> and <code>10</code></label>

    | Canonical address | Postcode |
    |---|---|
    | <code><mark>10</mark> DOWNING STREET LONDON</code> | <code><mark>SW1A 2AA</mark></code> |
    | <code><mark>10</mark> WHITEHALL LONDON</code> | <code><mark>SW1A 2AA</mark></code> |
    | <code class="excluded">11 DOWNING STREET LONDON</code> | `SW1A 2AA` |

    The rule keeps both addresses at number 10, even though they’re on
    different streets. No other blocking rule picks up number 11 here.
    **Splink scores two pairs**, one for each remaining address.

=== "2. Score"

    **How closely does each candidate match the input?**

    Splink compares the input with each candidate separately.
    The [Splink model (`splink_model.json`)](https://github.com/moj-analytical-services/uk_address_matcher/blob/main/uk_address_matcher/data/splink_model.json)
    sets how much each clue adds to or subtracts from the **match weight**.
    Higher weights mean stronger evidence. Weights can be negative.

    **Input** &nbsp; `10 DOWNNG STREET` · `SW1A 2AA`

    | Canonical address | Match weight |
    |---|---:|
    | `10 DOWNING STREET LONDON` | **10.49** |
    | `10 WHITEHALL LONDON` | 5.48 |

    Both candidates agree on the number and postcode. The street name
    separates them. `DOWNNG STREET` is only one letter away from
    `DOWNING STREET`. The figures can vary with the model version.

=== "3. Re-rank"

    **Which words help tell the candidates apart?**

    Now the matcher compares the shortlist side by side. Both candidates
    contain `10`, so the number alone cannot separate them. Only Downing
    Street shares the word `STREET` with the input.

    **Input** &nbsp; `10 DOWNNG STREET` · `SW1A 2AA`

    | Canonical address | Before | After |
    |---|---:|---:|
    | `10 DOWNING STREET LONDON` | 10.49 | **15.74** |
    | `10 WHITEHALL LONDON` | 5.48 | 6.08 |

    Downing Street stays first. Its lead grows from **5.01** to **9.66**
    points because it gets more credit for shared words and Whitehall
    loses points for missing `STREET`.

=== "4. Check"

    **Is the leading candidate convincing?**

    The trained classifier gives **only the leader** a provisional score
    between 0 and 1. It uses the runner-up’s weight to judge how far
    ahead the leader is.

    **Input** &nbsp; `10 DOWNNG STREET` · `SW1A 2AA`

    | Canonical address | Re-ranked weight | Provisional score |
    |---|---:|---:|
    | `10 DOWNING STREET LONDON` | 15.74 | **0.9647** |
    | `10 WHITEHALL LONDON` | 6.08 | — |

    Downing Street leads by **15.74 − 6.08 = 9.66** points. The classifier
    combines that lead with other clues, such as how closely the address
    text matches, to give Downing Street **0.9647**.

    That’s just below the **0.97** needed to skip review here. In the
    next step, **both candidates** get their own review score.

=== "5. Review"

    **Does Downing Street still win on a second look?**

    The contextual re-ranker checks how much of the input each candidate
    explains. It can also use evidence from other inputs. Here there’s
    just one, so the choice rests on the two addresses.

    | Canonical address | Review score |
    |---|---:|
    | `10 DOWNING STREET LONDON` | **0.967** |
    | `10 WHITEHALL LONDON` | 0.042 |

    The matcher uses both scores and allows for the possibility that
    neither address is right. It returns **10 Downing Street** with
    **0.969 confidence**. In a closer case, review can promote the
    runner-up or leave the input unmatched.

</div>

??? example waterfall "Follow the weights through to the final match"
    **Input** &nbsp; `10 DOWNNG STREET`

    **Canonical candidates**<br>
    <span class="candidate-a">D</span> `10 DOWNING STREET LONDON`<br>
    <span class="candidate-b">W</span> `10 WHITEHALL LONDON`

    Hover over a row, tap it or focus its label to see what changed.

    **Score and re-rank** · The upper line follows Downing Street and
    the lower line follows Whitehall. Each dot shows the running weight.
    The numbers show how much each group of clues adds or subtracts.

    | Evidence | Running weight | Downing | Whitehall |
    |---|:---:|---:|---:|
    | <button type="button" title="Before looking at the input, the model starts both addresses at the same low weight. Two randomly chosen addresses are unlikely to match.">Prior</button> | <i style="--from:0.0;--to:-24.99"></i><i style="--from:0.0;--to:-24.99"></i> | −24.99 | −24.99 |
    | <button type="button" title="Both candidates share the input postcode. This helps both by the same amount.">Postcode</button> | <i style="--from:-24.99;--to:-3.17"></i><i style="--from:-24.99;--to:-3.17"></i> | +21.82 | +21.82 |
    | <button type="button" title="Both candidates have the right number, 10. This step also accounts for how common the number is.">House number</button> | <i style="--from:-3.17;--to:5.32"></i><i style="--from:-3.17;--to:5.32"></i> | +8.49 | +8.49 |
    | <button type="button" title="The model compares the text without numbers and the street names. DOWNNG STREET is much closer to DOWNING STREET than to WHITEHALL.">Street text</button> | <i style="--from:5.32;--to:6.02"></i><i style="--from:5.32;--to:4.57"></i> | +0.69 | −0.75 |
    | <button type="button" title="The model looks at which words the input and candidates share and how common those words are. This favours Downing Street.">Distinctive words</button> | <i style="--from:6.02;--to:8.42"></i><i style="--from:4.57;--to:3.41"></i> | +2.40 | −1.16 |
    | <button type="button" title="The remaining comparisons, including address structure and name agreement, add the same amount to both candidates.">Other clues</button> | <i style="--from:8.42;--to:10.49"></i><i style="--from:3.41;--to:5.48"></i> | +2.07 | +2.07 |
    | <strong><button type="button" title="Splink has scored both pairs separately. Downing Street leads Whitehall by 5.01 points.">Splink weight</button></strong> | <i style="--from:10.49;--to:10.49"></i><i style="--from:5.48;--to:5.48"></i> | **10.49** | **5.48** |
    | <button type="button" title="Both candidates share 10 and the postcode with the input. Only Downing Street also shares STREET, so it gets more points.">Shared words</button> | <i style="--from:10.49;--to:15.74"></i><i style="--from:5.48;--to:7.73"></i> | +5.25 | +2.25 |
    | <button type="button" title="STREET appears in the input and in one candidate. Whitehall loses 1.65 points because it lacks that word.">Missing words</button> | <i style="--from:15.74;--to:15.74"></i><i style="--from:7.73;--to:6.08"></i> | 0 | −1.65 |
    | <strong><button type="button" title="Downing Street now leads by 9.66 points. The classifier uses that gap alongside other evidence.">Re-ranked weight</button></strong> | <i style="--from:15.74;--to:15.74"></i><i style="--from:6.08;--to:6.08"></i> | **15.74** | **6.08** |

    **Check and review** · The classifier scores the leader on a scale
    from 0 to 1. Review then scores both candidates. Only the chosen
    address gets a final confidence.

    | Decision | Score (0–1) | Downing | Whitehall |
    |---|:---:|---:|---:|
    | <button type="button" title="Only the leader gets a provisional score. Downing Street narrowly misses the cut-off for skipping review.">Classifier</button> | <b style="--a:96.47%"></b> | 0.9647 | — |
    | <button type="button" title="The contextual re-ranker checks how well each candidate explains the input. Whitehall matches the number and postcode but explains much less of the street name.">Contextual review</button> | <b style="--a:96.66%;--b:4.24%"></b> | 0.9666 | 0.0424 |
    | <strong><button type="button" title="The matcher uses labelled examples to turn the competing scores into a confidence for the winner. It also allows for neither address being right.">Final confidence</button></strong> | <b style="--a:96.9%"></b> | **0.969** | — |

    **The input matches 10 Downing Street.** The chart groups related
    comparisons and rounds the values from this example.

<script>
const waterfall = document.querySelector("details.waterfall");
function hideWaterfallTip() {
  const active = waterfall.querySelector('[role="tooltip"]:not([hidden])');
  if (active) active.hidden = true;
}
document.addEventListener("keydown", event => {
  if (event.key === "Escape") hideWaterfallTip();
});
waterfall.querySelectorAll("tbody tr").forEach((row, index) => {
  const button = row.querySelector("button");
  const tip = document.createElement("span");
  tip.id = "evidence-" + index;
  tip.setAttribute("role", "tooltip");
  tip.textContent = button.title;
  button.removeAttribute("title");
  button.setAttribute("aria-describedby", tip.id);
  const weights = Array.from(row.querySelectorAll("i"), bar => bar.style.getPropertyValue("--to"));
  if (weights.length) {
    const totals = document.createElement("strong");
    totals.textContent = "Running weights · Downing " + weights[0] + " · Whitehall " + weights[1];
    tip.append(totals);
  }
  tip.hidden = true;
  row.cells[0].append(tip);
  function show() {
    hideWaterfallTip();
    tip.hidden = false;
    tip.classList.toggle("below", row.getBoundingClientRect().top < tip.offsetHeight + 80);
  }
  function hide() { tip.hidden = true; }
  row.onpointerenter = event => { if (event.pointerType === "mouse") show(); };
  row.onpointerleave = event => { if (event.pointerType === "mouse") hide(); };
  row.onclick = () => {
    button.focus({preventScroll: true});
    show();
  };
  button.onfocus = show;
  button.onblur = hide;
});
</script>

## Reading the results table

Here are the exact match and Splink examples alongside an unmatched
input. The **Canonical** column shows the address the matcher chose.
The Splink example uses the **balanced** profile. Confidence is rounded
to three decimal places. A dash means the field is empty.

| Input | Canonical | Match reason | Confidence |
|---|---|---|---:|
| `10 DOWNINGSTREET` | `10 DOWNING STREET` | `exact_no_whitespace: full match after removing whitespace` | — |
| `10 DOWNNG STREET` | `10 DOWNING STREET LONDON` | `splink: probabilistic match` | 0.969 |
| `99 LUNAR DRIVE` | — | — | — |

**Match reason** (`match_reason`) tells you how the matcher chose the
address. Removing spaces was enough for the first input. The second
needed Splink because the street name was misspelt.

**Confidence** (`match_confidence`) estimates how likely the choice is to
be correct, from 0 to 1. Only the bundled Splink model with re-ranking
reports it. The first row has a match but no score because a rule settled
it. Lunar Drive has no canonical address, so it was left unmatched.

See [Choosing a matching threshold](https://moj-analytical-services.github.io/uk_address_matcher/choosing_a_matching_threshold/)
for guidance on which matches to accept.
