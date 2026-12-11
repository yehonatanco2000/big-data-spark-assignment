import sys
from pyspark import SparkContext, SparkConf

def better(a, b):
    # a, b = (number_of_words, line). Keep the line with more words (tie -> alphabetically smaller line)
    if a[0] != b[0]:
        return a if a[0] > b[0] else b
    return a if a[1] <= b[1] else b

if __name__ == "__main__":
    if len(sys.argv) != 2:
        print("Usage: count_words_in_line <input_folder>", file=sys.stderr)
        sys.exit(-1)

    conf = SparkConf().setAppName("count_words_in_line")
    sc = SparkContext(conf=conf)

    text_file = sc.textFile("hdfs://" + sys.argv[1])

    # for every line of every book: (number of words in the line, the line itself)
    lines = text_file.map(lambda line: (len(line.split()), line))

    best = lines.reduce(better)

    print("--------------------------------------------")
    print("Biggest number of words in a single line: " + str(best[0]))
    print("The line:")
    print(best[1])
    print("--------------------------------------------")
