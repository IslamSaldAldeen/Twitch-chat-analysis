# Toxicity evaluation

How well does the toxicity model (`roberta_toxicity_classifier_s_nlp`, Spark NLP) find toxic messages in Twitch chat? There is no labelled Twitch data, so a sample of real chat was labelled by hand and compared with the model output.

## Method

1. **Data.** One recorded chat session, scored with `ToxicityLabelExport`. It uses the same message filter and model pipeline as the streaming job (`ToxicityPipeline`): only `type = "message"`, no service bots, no `!commands`. 21,879 messages were scored and 464 (2.1%) were flagged toxic.
2. **Sample.** 100 random flagged messages and 200 random not-flagged messages (Spark `rand` with seed 42). Both groups were mixed in random order.
3. **Blind labelling.** The labelling file (`to_label.csv`) contains only the message, without the model output, so the labels are not influenced by the model. The model output is in a separate key file (`to_label_key.csv`).
4. **Labelling rule.**
   - **Toxic:** an insult, slur or harassment aimed at a person or a group.
   - **Not toxic:** swearing used as hype or surprise, emotes, spam, and criticism of things (a game, a video, a decision).
   - Uncertain cases were reviewed by hand a second time before the final label.
5. **Scoring.** Precision comes from the flagged sample and the miss rate from the not-flagged sample. Both rates are then scaled to the full-run totals to estimate recall and the true toxic share. Intervals are 95% Wilson intervals.
6. **Timeout check.** The export also marks messages that were followed by a timeout or ban of the same user in the same channel within 60 seconds. This is a weak second signal: moderators time users out for many reasons other than toxicity.

The repository holds the labels and the key without usernames or message text: `data/eval/toxicity_labels.csv` (`msg_id,label`) and `data/eval/toxicity_label_key.csv` (`msg_id,is_toxic,timed_out_after`).

## Results

Output of `scripts/score_toxicity_labels.py`:

| Measure | Value | 95% Wilson interval |
|---|---|---|
| Precision (flagged sample) | 7.0% (7/100) | 3.4% – 13.7% |
| Miss rate (not-flagged sample) | 1.5% (3/200) | 0.5% – 4.3% |
| Estimated recall | 9.2% | |
| Estimated true toxic share | 1.6% | |
| Model toxic share | 2.1% | |

Scaled to the full run, about 354 messages are toxic: about 32 of them flagged and about 321 missed.

The estimated recall and true share come from two small samples and inherit their uncertainty. With the interval ends instead of the point values, recall lies anywhere between about 2% and 37%, and the true toxic share between about 0.6% and 4.5%. Recall is the least certain number: the 3 misses out of 200 are multiplied by more than 21,000 not-flagged messages.

Timeout check: 5 messages of the sample were followed by a timeout or ban within 60 seconds. The model flagged 3 of them, and none of the 5 was labelled toxic, so in this sample the timeouts were for other reasons than toxic messages.

### False alarms (flagged, not toxic)

Most of the 93 false alarms are swearing or crude words used as hype, surprise or a joke, with no target. Paraphrased examples:

- "LET'S F***ING GO" after a good play
- "what the f*** am I looking at"
- "that game is hard as f***"
- "oh f*** no"
- "that sounded like a brick, s***"
- very short messages such as "F", "FFFFF" or "DAMN", typed when something goes wrong on stream

### Misses (not flagged, toxic)

The 3 misses are short insults without any swear word: the slurs "sped" and "r*tard" as one-word messages, and a rude emote aimed at another user with an @mention. The model does not recognise them as insults, probably because they are short, slang, or rare in its training data.

## Conclusion

- The model reacts mostly to swearing, not to toxicity. In Twitch chat, swearing is usually hype, so most flagged messages are not toxic (precision 7%).
- Real insults in chat are often short slang slurs that the model does not flag.
- The real toxic share (about 1.6%) is lower than the model's 2.1%, but the model also flags the wrong messages: a high toxic share in a window means "a lot of swearing" more than "a toxic chat".
- Recall is very uncertain (about 2% to 37%) with this sample size. A larger not-flagged sample would be needed to measure it well.
- For the dashboard and the stream reports, `toxic_share` should be read as a swearing indicator, and toxicity alerts as a hint to look at the chat, not as proof.

## How to reproduce

1. Export the scored messages and the labelling sample (see "Toxicity evaluation" in the README). Without arguments it reads `data/sample/chat_sample.jsonl` and writes to `output/toxicity_eval`:

   ```powershell
   sbt "runMain com.twitchchatpulse.toxicity.ToxicityLabelExport data/recordings/<session>/chat_messages.jsonl output/toxicity_eval"
   ```

2. Label `to_label.csv` with the rule above (fill the `label` column), then keep only `msg_id,label` in `data/eval/toxicity_labels.csv`, and `msg_id,is_toxic,timed_out_after` from `to_label_key.csv` in `data/eval/toxicity_label_key.csv`.
3. Score the labels. The totals are printed by the export at the end of its run:

   ```powershell
   py scripts/score_toxicity_labels.py --scored-total 21879 --flagged-total 464
   ```
