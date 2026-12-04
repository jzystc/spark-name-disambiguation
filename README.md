# Name Disambiguation

Supervised author-name disambiguation on Spark 3. Papers that share a name become vertices. A logistic regression scores candidate pairs, and connected components of the positive edges are the predicted people.

## Architecture

Two entry points share the tokenizer and the similarity functions. `TrainingUtil` only fits Word2Vec. `NameDisambiguation` loads that model and runs training, disambiguation, or both. Spark and Hadoop stay on the cluster classpath.

```mermaid
flowchart LR
  subgraph entry [Entry points]
    main[NameDisambiguation]
    w2vMain[TrainingUtil]
  end

  subgraph prep [Preparation]
    json[JsonSource and JsonUtil]
    data[DataPreparation]
    text[TextFeaturizer]
  end

  subgraph score [Scoring]
    sim[SimilarityUtil]
    math[SimilarityMath]
    train[TrainingUtil.trainLR]
  end

  subgraph cluster [Clustering]
    graph[AuthorNetwork]
    eval[AnalysisUtil]
  end

  main --> data
  main --> train
  main --> graph
  w2vMain --> text
  data --> json
  data --> text
  data --> sim
  sim --> math
  train --> text
  graph --> eval
```

`train` and `disambiguate` use the same vertex and pair stages. The classifier is saved between them when `--mode all`.

```mermaid
flowchart TB
  pubs[Publications JSON]
  assign[Name to paper assignments]
  venues[Venue text]
  corpus[Text corpus]

  pubs --> load[Spark JSON reader]
  assign --> load
  load --> filter[Drop rows missing title year venue or org]
  venues --> encode[Word2Vec encode]
  corpus --> w2v[Fit Word2Vec]
  w2v --> encode
  filter --> encode

  encode --> vertices[Vertices partitioned by name]
  vertices --> choose{Papers in the name}
  choose -->|"at most max-clique"| clique[All unordered pairs]
  choose -->|more papers| lsh[LSH on org and text vectors]
  clique --> features[Five features: org coauthor text year venue]
  lsh --> features

  features --> split[Fit slice validation fold holdout]
  split --> model[Logistic regression]
  model --> predict[Score pairs]
  features --> predict
  predict --> positive[Edges at or above threshold]
  positive --> cc[Connected components]
  vertices --> tables[Parquet vertices edges clusters]
  positive --> tables
  cc --> tables
  tables --> f1[Pairwise F1 from the contingency table]
```

## Algorithm

1. Block papers by author name.
2. Encode title, abstract, organization, and venue with one Word2Vec model.
3. For a name with at most `--max-clique` papers (default 400), compare every unordered pair. Larger blocks use Bucketed Random Projection LSH on the organization and text vectors, so each paper is compared with a bounded neighborhood instead of a full clique.
4. Score each pair with org cosine, coauthor Jaccard, text cosine, year similarity `exp(-|y1-y2|/10)`, and venue cosine.
5. Train a logistic regression. The decision threshold is chosen on a validation fold. Reported precision and recall use the unfiltered holdout, including negative pairs.
6. Keep edges at or above `--threshold` and run connected components on that positive subgraph only.

## Requirements

* Java 11 or 17 (the code targets JVM 8 bytecode)
* Scala 2.12
* Spark 3.5.x built for Scala 2.12
* Hadoop 3.3.x on the cluster

Spark and Hadoop are `provided`. `mvn package` writes a jar you submit to an existing Spark 3.5 cluster. The application does not set a master; `spark-submit --master` does.

## Build

```bash
mvn test package
```

The packaged jar is `target/spark-name-disambiguation-1.0.jar`.

## Input

Publications, assignments, and venues can be JSON Lines, a JSON array, or (for publications and assignments) one JSON object.

Publications, one object per line:

```json
{"paperId":"1","title":"...","abstract":"...","year":2020,"venue":"KDD","authors":[{"name":"hongbin_liang","org":"csu"}]}
```

A single object keyed by paper id is also accepted. Papers missing a title, year, venue, or the focal author's organization are skipped. A venue string that is not in the venue table is kept and given a zero vector.

Assignments, either flat rows or a name map:

```json
{"name":"hongbin_liang","authorId":"a1","paperId":"1"}
```

```json
{"hongbin_liang":{"a1":["1","2"]}}
```

Venues:

```json
{"venue":"KDD","text":"knowledge discovery and data mining"}
```

JSON Lines scale across the cluster. A single multi-gigabyte JSON object is parsed as one file.

## Train a Word2Vec model

```bash
spark-submit --master spark://driver:7077 \
  --class util.TrainingUtil \
  target/spark-name-disambiguation-1.0.jar \
  hdfs://namenode:9000/corpus.txt \
  hdfs://namenode:9000/word2vec \
  100
```

The corpus is a text file with one document per line. The saved model directory is then passed as `--w2v`.

## Run disambiguation

```bash
spark-submit --master spark://driver:7077 \
  --executor-cores 2 \
  --executor-memory 4G \
  --driver-memory 8G \
  --conf spark.default.parallelism=300 \
  --class NameDisambiguation \
  target/spark-name-disambiguation-1.0.jar \
  --mode all \
  --pubs hdfs://namenode:9000/kdd/pubs.json \
  --train hdfs://namenode:9000/kdd/name_train.json \
  --test hdfs://namenode:9000/kdd/name_test.json \
  --venues hdfs://namenode:9000/kdd/venues.json \
  --w2v hdfs://namenode:9000/word2vec/word2vec_100 \
  --model hdfs://namenode:9000/kdd/lr \
  --output hdfs://namenode:9000/kdd/result \
  --checkpoint hdfs://namenode:9000/kdd/checkpoint \
  --partitions 300 \
  --threshold 0.5 \
  --max-clique 400 \
  --lsh-distance 2.0
```

`--mode train` only fits the classifier. `--mode disambiguate` loads `--model` and writes results. `--mode all` does both. There is no interactive prompt.

`--partitions` is the shuffle, vertex, and pair-generation partition count. Do not pass a master in the arguments.

Output:

* `output/vertices` parquet: `vid`, `name`, `paperId`, `authorId`
* `output/edges` parquet: pair ids, `prediction`, `positiveProbability`
* `output/clusters` parquet: `vid`, `name`, `paperId`, `authorId`, `component`

When author ids are present, the driver logs a pairwise F1 computed from the cluster contingency table.

## File structure

* `NameDisambiguation`: argument parsing and the train / disambiguate stages
* `util.DataPreparation`: JSON loading, vertex construction, candidate pairs
* `util.TrainingUtil`: shared tokenizer, logistic regression, optional Word2Vec training
* `util.SimilarityUtil` and `util.SimilarityMath`: cosine, Jaccard, year similarity
* `network.AuthorNetwork`: positive-edge connected components and Parquet graph I/O
* `util.AnalysisUtil`: pairwise F1 and per-name cluster JSON

## Reference

```
@article{chen2021supervised,
  title={A supervised and distributed framework for cold-start author disambiguation in large-scale publications},
  author={Chen, Yibo and Jiang, Zhiyi and Gao, Jianliang and Du, Hongliang and Gao, Liping and Li, Zhao},
  journal={Neural Computing and Applications},
  pages={1--16},
  year={2021},
  publisher={Springer}
}
```
