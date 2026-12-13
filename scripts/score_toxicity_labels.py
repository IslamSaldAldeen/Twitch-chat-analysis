"""Scores the hand labels of the toxicity evaluation sample.

Reads two CSV files made from the ToxicityLabelExport output:
  - labels: msg_id,label            (the hand label of each sampled message)
  - key:    msg_id,is_toxic,timed_out_after   (the model output for the same messages)

The sample has two parts: messages the model flagged as toxic and messages it did not flag.
From them the script prints:
  - precision:  share of flagged messages that are really toxic
  - miss rate:  share of not-flagged messages that are really toxic
  - 95% Wilson intervals for both
  - estimated recall and estimated true toxic share for the full run, by scaling both
    rates to the full-run totals (messages scored and messages flagged)
  - the timeout check: how the messages followed by a timeout or ban were labelled

Standard library only. Run from the repository root:
  python scripts/score_toxicity_labels.py
  python scripts/score_toxicity_labels.py --scored-total 21879 --flagged-total 464
"""

import argparse
import csv
import math
import os
import sys

TRUE_VALUES = {"1", "true", "yes", "y", "toxic"}
FALSE_VALUES = {"0", "false", "no", "n", "not_toxic", "not toxic", "nontoxic", "non-toxic", "clean"}


def parse_bool(value, field, msg_id):
    text = (value or "").strip().lower()
    if text in TRUE_VALUES:
        return True
    if text in FALSE_VALUES:
        return False
    sys.exit(f"Unknown {field} value '{value}' for msg_id {msg_id}")


def read_csv(path, columns):
    if not os.path.isfile(path):
        sys.exit(f"File not found: {path}")
    with open(path, encoding="utf-8", newline="") as f:
        reader = csv.DictReader(f)
        missing = [c for c in columns if c not in (reader.fieldnames or [])]
        if missing:
            sys.exit(f"{path} is missing the column(s): {', '.join(missing)}")
        return list(reader)


def wilson(successes, n, z=1.96):
    """95% Wilson score interval for a proportion, as (low, high)."""
    if n == 0:
        return 0.0, 0.0
    p = successes / n
    denominator = 1 + z * z / n
    centre = (p + z * z / (2 * n)) / denominator
    half = z * math.sqrt(p * (1 - p) / n + z * z / (4 * n * n)) / denominator
    return max(0.0, centre - half), min(1.0, centre + half)


def pct(x):
    return f"{100 * x:.1f}%"


def main():
    parser = argparse.ArgumentParser(description="Score the toxicity evaluation labels.")
    parser.add_argument("--labels", default="data/eval/toxicity_labels.csv",
                        help="CSV with msg_id,label (default %(default)s)")
    parser.add_argument("--key", default="data/eval/toxicity_label_key.csv",
                        help="CSV with msg_id,is_toxic,timed_out_after (default %(default)s)")
    parser.add_argument("--scored-total", type=int, default=21879,
                        help="messages scored in the full run (default %(default)s)")
    parser.add_argument("--flagged-total", type=int, default=464,
                        help="messages flagged toxic in the full run (default %(default)s)")
    args = parser.parse_args()

    labels = {}
    for row in read_csv(args.labels, ["msg_id", "label"]):
        labels[row["msg_id"]] = parse_bool(row["label"], "label", row["msg_id"])

    key = read_csv(args.key, ["msg_id", "is_toxic", "timed_out_after"])
    missing = [row["msg_id"] for row in key if row["msg_id"] not in labels]
    if missing:
        sys.exit(f"{len(missing)} sampled message(s) have no label, first: {missing[0]}")

    flagged = [row for row in key if parse_bool(row["is_toxic"], "is_toxic", row["msg_id"])]
    not_flagged = [row for row in key if row not in flagged]
    if not flagged or not not_flagged:
        sys.exit("The key needs both flagged and not-flagged messages")

    true_positives = sum(labels[row["msg_id"]] for row in flagged)
    missed = sum(labels[row["msg_id"]] for row in not_flagged)

    precision = true_positives / len(flagged)
    miss_rate = missed / len(not_flagged)
    precision_low, precision_high = wilson(true_positives, len(flagged))
    miss_low, miss_high = wilson(missed, len(not_flagged))

    # Scale both sample rates to the full run
    scored, flagged_total = args.scored_total, args.flagged_total
    not_flagged_total = scored - flagged_total
    est_true_flagged = precision * flagged_total
    est_missed = miss_rate * not_flagged_total
    est_toxic = est_true_flagged + est_missed
    est_recall = est_true_flagged / est_toxic if est_toxic > 0 else 0.0

    print("Toxicity evaluation")
    print("===================")
    print(f"Labelled sample: {len(key)} messages ({len(flagged)} flagged, {len(not_flagged)} not flagged)")
    print(f"Full run:        {scored} scored, {flagged_total} flagged ({pct(flagged_total / scored)})")
    print()
    print(f"{'Measure':<34}{'Value':>18}{'95% Wilson interval':>24}")
    print(f"{'Precision (flagged sample)':<34}"
          f"{pct(precision) + f' ({true_positives}/{len(flagged)})':>18}"
          f"{pct(precision_low) + ' - ' + pct(precision_high):>24}")
    print(f"{'Miss rate (not-flagged sample)':<34}"
          f"{pct(miss_rate) + f' ({missed}/{len(not_flagged)})':>18}"
          f"{pct(miss_low) + ' - ' + pct(miss_high):>24}")
    print(f"{'Estimated recall':<34}{pct(est_recall):>18}")
    print(f"{'Estimated true toxic share':<34}{pct(est_toxic / scored):>18}")
    print(f"{'Model toxic share':<34}{pct(flagged_total / scored):>18}")
    print()
    print(f"Estimated toxic messages in the full run: {est_toxic:.0f} "
          f"({est_true_flagged:.0f} flagged, {est_missed:.0f} missed)")

    timed_out = [row for row in key if parse_bool(row["timed_out_after"], "timed_out_after", row["msg_id"])]
    print()
    print("Timeout check (sampled messages followed by a timeout or ban within 60 s)")
    print(f"  timed out:                  {len(timed_out)}")
    print(f"  flagged by the model:       {sum(row in flagged for row in timed_out)}")
    print(f"  labelled toxic:             {sum(labels[row['msg_id']] for row in timed_out)}")
    print(f"  flagged and labelled toxic: "
          f"{sum(row in flagged and labels[row['msg_id']] for row in timed_out)}")


if __name__ == "__main__":
    main()
