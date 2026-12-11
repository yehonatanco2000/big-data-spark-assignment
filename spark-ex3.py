import sys
from pyspark import SparkContext, SparkConf

if __name__ == "__main__":
    if len(sys.argv) != 2:
        print("Usage: wordcount <input_folder>", file=sys.stderr)
        sys.exit(-1)

    conf = SparkConf().setAppName("ex3-s3a")
    sc = SparkContext(conf=conf)

    text_file = sc.textFile("s3a://" + sys.argv[1])

    counts = text_file.flatMap(lambda line: line.split(" ")) \
             .map(lambda word: (word, 1)) \
             .reduceByKey(lambda a, b: a + b) \
             .filter(lambda x: len(x[0])>5)

    # "takeOrdered" is an action.
    list = counts.takeOrdered(40, key = lambda x: -x[1])

    print("--------------------------------------------")
    print(*list, sep="\n")
    print("--------------------------------------------")
