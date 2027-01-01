# Replies with section signs of their own, in a package

`package.jsonl` is a `harness-move/v1` package, written by Model Runner's own exporter from a chat of three turns (stand-in model, synthetic texts). Model Runner wrote these replies under the newer rule
for section signs: only a number that the model copied from its messages is taken out (`§12§`), a section sign of the text stays.

| Entry | Text that every reader has to show after the import |
|---|---|
| 2 | `§ 433 BGB applies.` |
| 4 | `See § 433 BGB here.` |
| 6 | `§ 433 BGB applies too.` |

The package carries the text as the source showed it and not the rule. An importer that cleans again with the older rule would show `433 BGB applies.`

One known exception, the same on both sides: a text that begins with a bare `§5 ` once a copied number before it is gone (`§12§ §5 of the contract`) is cleaned once more by either rule.
