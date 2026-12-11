import sys
from pyspark import SparkContext, SparkConf

if __name__ == "__main__":
    if len(sys.argv) != 2:
        print("Usage: wordcount <input_folder>", file=sys.stderr)
        sys.exit(-1)

    conf = SparkConf().setAppName("ex2-distinct-cache")
    sc = SparkContext(conf=conf)

    text_file = sc.textFile("hdfs://" + sys.argv[1])

    # reduceByKey on ALL the words - no filter by word length
    # cache() so the files are not read from the disk again (used by two actions: takeOrdered and count)
    counts = text_file.flatMap(lambda line: line.split(" ")) \
             .map(lambda word: (word, 1)) \
             .reduceByKey(lambda a, b: a + b) \
             .cache()

    # "takeOrdered" is an action.
    list = counts.takeOrdered(40, key = lambda x: -x[1])

    print("--------------------------------------------")
    print(*list, sep="\n")
    print("--------------------------------------------")

    # every key is one distinct word -> the number of distinct words (ALL words)
    print(counts.count())
