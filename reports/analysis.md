# Analysis

Top-5 next words for 10 word pairs, taken from the final output of the full run. The next words
are in the order of the output, by probability descending.

| # | Pair | Top-5 next words | Reasonable? |
|---|---|---|---|
| 1 | human rights | abuses, organizations, issues, groups, law | Yes |
| 2 | high school | teachers, student, diploma, level, seniors | Yes |
| 3 | real estate | agent, broker, `;`, market, taxes | Yes |
| 4 | health care | needs, professional, reform, systems, facility | Yes |
| 5 | Pearl Harbor | attack, `:`, Attack, `(`, `;` | Yes |
| 6 | Prime Minister | Churchill, `(`, `)`, Winston, Nehru | Yes |
| 7 | Supreme Court | decisions, Justice, upheld, `(`, `;` | Partly |
| 8 | United States | National, entered, Bank, Census, Code | Partly |
| 9 | New York | `—`, Academy, Review, Historical, Journal | No |
| 10 | World War | `(`, `1`, `n`, III, `;` | No |

## Judgment

- **Pairs 1-6: reasonable.** The words are natural continuations. For example, "abuses" after
  "human rights", "attack" after "Pearl Harbor", and names of prime ministers after
  "Prime Minister".
- **Supreme Court and United States: partly reasonable.** The words are correct, but the most
  common continuations are missing from the output:
  - "Supreme Court ruled", "held" and "decision";
  - "United States Government", "Army", "Congress" and "Senate".
- **New York: not reasonable.** The first place is a dash, and "New York Times", "City" and
  "State" are missing.
- **World War: not reasonable.**
  - "World War II" is missing.
  - "World War I" was removed because "I" is a stop word.
  - `1` and `n` are probably OCR errors for "I" and "II".

## Why some results are weak

1. **Very frequent trigrams are missing.** When N_r^0 + N_r^1 = 0 the formula is 0/0, and these
   trigrams are skipped, as instructed in the course forum. This happens only for very large r,
   so it removes the most common continuations of common pairs. None of the missing trigrams
   above contains a stop word.
2. **Punctuation marks are tokens in the corpus,** and the given stop-word list does not remove
   them.
3. **The stop-word list removes some natural answers,** such as "system" in "health care system"
   and "I" in "World War I".

Points 2 and 3 could be improved with a better stop-word list, which the assignment allows.
