# Choosing a matching threshold

## What does match confidence mean?

`match_confidence` is a score from 0 to 1 for the property Splink has chosen. A higher score means the evidence points more strongly to that property. A close alternative can lower the score even when the address looks like a good match. See the [matching walkthrough](how_matching_works.md#probabilistic-matching-with-splink) for a worked example.

With the default Splink model and reranking enabled, you can set the lowest score you will accept.

```python
from uk_address_matcher import SplinkStage

stage = SplinkStage(minimum_match_confidence=0.95)
```

This keeps Splink matches scoring **0.95 or above**. A lower score leaves the address unmatched. The threshold never changes the chosen property or affects matches made by earlier stages.

## Balanced and precision modes

Splink offers two ways to decide which matches to keep. You can use either without setting a minimum confidence.

- **Balanced** is the default. Use `SplinkStage()` when you want to match more addresses and can review uncertain results.
- **Precision** keeps a stricter subset of the same matches. Use `SplinkStage(acceptance_profile="precision")` when a wrong match costs more than leaving an address unmatched.

In either mode, `minimum_match_confidence` filters the matches that the mode accepts.

## Precision and recall

**Precision** is the proportion of returned matches that were correct. **Recall** is the proportion of labelled addresses matched correctly.

We replayed Splink shortlists for 133,971 labelled residential addresses in Aberdeenshire, Cornwall and Rhondda. For each council, we fitted and calibrated the contextual model on the other two.

| Minimum confidence | Balanced<br>Precision | Balanced<br>Recall | Precision mode<br>Precision | Precision mode<br>Recall |
|---|---:|---:|---:|---:|
| None | 98.68% | 97.24% | 99.50% | 94.15% |
| 0.80 | 99.16% | 96.26% | 99.50% | 94.14% |
| 0.90 | 99.36% | 95.18% | 99.50% | 94.08% |
| 0.94 | 99.51% | 93.90% | 99.51% | 93.90% |
| 0.95 | 99.55% | 93.34% | 99.55% | 93.34% |
| 0.96 | 99.58% | 92.54% | 99.58% | 92.54% |
| 0.98 | 99.67% | 88.71% | 99.67% | 88.71% |
| 0.99 | 99.78% | 80.15% | 99.78% | 80.15% |

In balanced mode, raising the minimum confidence from 0.95 to 0.99 gained 0.23 percentage points of precision but lost 13.19 points of recall. Check the trade-off on [a labelled sample of your own data](get_started.md#using-labelled-data).

### Why did a 0.95 minimum give 99.55% precision?

The answer depends on which matches you count.

| Matches in the replay | Returned | Correct | Precision |
|---|---:|---:|---:|
| Scores from 0.95 up to, but excluding, 0.96 | 1,122 | 1,071 | 95.45% |
| All scores of 0.95 or higher | 125,615 | 125,046 | 99.55% |

The first row covers a narrow band of scores. The second includes that band
**and** all higher scores. Only 569 of the 125,615 matches kept were wrong.
