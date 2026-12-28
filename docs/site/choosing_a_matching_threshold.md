# Choosing a matching threshold

Start with **balanced** to find more correct matches. Choose **precision** if linking to the wrong address would be more costly than leaving one unmatched.

## What does the score mean?

`match_confidence` runs from 0 to 1. It estimates how likely the chosen property
is to be correct for one input. A minimum sets the lowest score you will accept.
To measure **precision**, check how many of the matches you kept were correct.

Suppose you enter ‘12 Rose Lane’. If the canonical data includes both ‘Flat 1, 12 Rose Lane’ and ‘Flat 2, 12 Rose Lane’, either could fit. The second plausible address lowers confidence in the first. Adding ‘Flat 1’ helps the matcher tell them apart.

The matcher also considers other inputs that point to the same property. With `matching_num_chunks` above 1, it can only compare inputs in the same chunk. This can change scores and matches. We used the default of 1 below.

## How does the matcher decide?

```mermaid
flowchart TD
    A["1. Blocking"] --> B["2. Splink weights"]
    B --> C["3. Rerank shortlist"]
    C --> D["4. First-pass classifier"]
    D --> E{"Clear and undisputed?"}
    E -->|Yes| F["Keep the leader"]
    E -->|No| G["5. Contextual reranking"]
    G --> H{"One eligible winner?"}
    H -->|No| X["Leave unmatched"]
    H -->|Yes| J["Calculate confidence"]
    F --> J
    J --> K{"Meets profile and minimum?"}
    K -->|Yes| L["Report the match"]
    K -->|No| X
```

The [matching walkthrough](how_matching_works.md#probabilistic-matching-with-splink) shows what each step checks. The first classifier gives the leading property a provisional score from 0 to 1.

If the choice is uncertain or another input points to the same property, the matcher looks again. It can keep the leader, promote the runner-up or leave the address unmatched.

Only the final `match_confidence` is compared with your minimum. A higher minimum can remove a match, but it cannot change which property wins.

## Setting a minimum

Use this as the last stage in your matcher's `stages` list.

```python
from uk_address_matcher import SplinkStage

stage = SplinkStage(
    acceptance_profile="precision",
    minimum_match_confidence=0.96,
)
```

The profile chooses which matches to accept. Here the minimum keeps scores of **0.96 or above** and leaves the rest unmatched. Omit `minimum_match_confidence` to use the profile on its own. Earlier stages are unaffected. Read `match_confidence` in `matcher.match().matches()`. Only matches from the bundled Splink model with reranking enabled have a confidence score.

## How many matches will I keep?

**Precision** is the percentage of returned matches that were correct. **Recall** is the percentage of all labelled addresses we matched correctly.

We replayed saved `SplinkStage` shortlists for 133,971 residential addresses from Aberdeenshire, Cornwall and Rhondda. For each council, we fitted the contextual model and calibrated the scores on the other two.

| Minimum | Balanced<br>Precision | Balanced<br>Recall | Precision mode<br>Precision | Precision mode<br>Recall |
|---|---:|---:|---:|---:|
| None | 98.68% | 97.24% | 99.50% | 94.15% |
| 0.80 | 99.16% | 96.26% | 99.50% | 94.14% |
| 0.90 | 99.36% | 95.18% | 99.50% | 94.08% |
| 0.94 | 99.51% | 93.90% | 99.51% | 93.90% |
| 0.95 | 99.55% | 93.34% | 99.55% | 93.34% |
| 0.96 | 99.58% | 92.54% | 99.58% | 92.54% |
| 0.98 | 99.67% | 88.71% | 99.67% | 88.71% |
| 0.99 | 99.78% | 80.15% | 99.78% | 80.15% |

### Why did a 0.95 minimum give 99.55% precision?

The answer depends on which matches you count.

| Matches in the replay | Returned | Correct | Precision |
|---|---:|---:|---:|
| Scores from 0.95 up to, but excluding, 0.96 | 1,122 | 1,071 | 95.45% |
| All scores of 0.95 or higher | 125,615 | 125,046 | 99.55% |

The first row covers a narrow band of scores. The second includes that band
**and** all higher scores. Only 569 of the 125,615 matches kept were wrong.

Precision mode already withholds some matches that balanced accepts, so a
low minimum can make little difference. At 0.94 and above both profiles kept
the same matches in this trial. Check a labelled sample of your own addresses
before choosing a minimum.

## Existing settings

Use `minimum_match_confidence` to filter matches from the bundled model. There is no direct conversion from a gap in match weights to a confidence score. The original `match_weight` and `distinguishability` are still available for inspection.

`minimum_distinguishability` is only configurable with custom Splink settings or when reranking is disabled. These runs do not produce confidence scores.

See [performance and benchmarking](./performance.md) to check the trade-off on your own data.
