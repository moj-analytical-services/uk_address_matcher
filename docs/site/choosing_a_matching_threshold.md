# Choosing a matching threshold

Start with **balanced** to match more addresses. Choose **precision** if a wrong match costs more than leaving an address unmatched.

With the bundled Splink model and reranking enabled, `match_confidence` ranges from 0 to 1. Higher scores indicate stronger support for the chosen match.

```python
from uk_address_matcher import SplinkStage

stage = SplinkStage(acceptance_profile="balanced", minimum_match_confidence=0.95)
```

This keeps Splink matches scoring 0.95 or above. The minimum can remove a match but cannot change the winner or affect earlier stages. Omit it to use the profile alone.

## Precision and recall

**Precision** is the proportion of returned matches that were correct. **Recall** is the proportion of labelled addresses matched correctly.

We replayed Splink shortlists for 133,971 labelled residential addresses in Aberdeenshire, Cornwall and Rhondda. For each council, we fitted and calibrated the contextual model on the other two.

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

Raising the balanced minimum from 0.95 to 0.99 gained 0.23 percentage points of precision but lost 13.19 points of recall. Check the trade-off on [a labelled sample of your own data](get_started.md#using-labelled-data).
