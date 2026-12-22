# Banking77 subset

Source: [PolyAI-LDN Banking77 test CSV at 57ec275](https://github.com/PolyAI-LDN/task-specific-datasets/blob/57ec275d8078af65b7731c2a98be812d844a6d6b/banking_data/test.csv).
PolyAI-LDN licenses the dataset under [CC BY 4.0](https://creativecommons.org/licenses/by/4.0/).

Citation: Iñigo Casanueva, Tadas Temčinas, Daniela Gerz, Matthew Henderson, and Ivan Vulić (2020).
[Efficient Intent Detection with Dual Sentence Encoders](https://arxiv.org/abs/2003.04807).

The script selects eight card intents from the original test split.
It filters duplicate texts after case and space normalization, then uses seed 2026 to select 20 rows per intent.
It assigns 10 rows per intent to dev and 10 to test, with no overlap.
The JSONL files keep the original text and labels and add IDs from the CSV row numbers.
