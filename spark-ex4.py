import sys
from pyspark import SparkContext, SparkConf

def clean(word):
    # remove commas / dots at the END of the word
    return word.rstrip(",.")

def is_valid(word):
    # only alpha characters (no '-', ':', digits ...)
    return len(word) > 0 and word.isalpha()

def longer(a, b):
    # reduce() function: keep the longer word (tie -> alphabetically smaller)
    if len(a) > len(b):
        return a
    if len(b) > len(a):
        return b
    return a if a <= b else b

if __name__ == "__main__":
    if len(sys.argv) != 2:
        print("Usage: longest-word <input_folder>", file=sys.stderr)
        sys.exit(-1)

    conf = SparkConf().setAppName("ex4-longest-word")
    sc = SparkContext(conf=conf)

    text_file = sc.textFile("hdfs://" + sys.argv[1])

    words = text_file.flatMap(lambda line: line.split()) \
                     .map(clean) \
                     .filter(is_valid)

    longest = words.reduce(longer)

    print("--------------------------------------------")
    print("The longest word is: " + longest)
    print("Its length (alpha characters): " + str(len(longest)))
    print("--------------------------------------------")
