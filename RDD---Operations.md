###Basics

    1. lines = sc.textFile("data.txt")
    2. lineLengths = lines.map(lambda s: len(s))
    3. lineLengths.persist()
    4. totalLength = lineLengths.reduce(lambda a, b: a + b)

* Line 1 defines a base RDD from an external file. _lines_ is merely a pointer to the file.
* The 2nd line defines lineLengths as the result of a map transformation. lineLengths is not immediately computed, due to laziness. 
* 3rd line makes lineLengths to be saved in memory after the first time it is computed, in case we want to use lineLengths later.
* 4th line run reduce, which is an action. At this point Spark breaks the computation into tasks to run on separate machines, and each machine runs both its part of the map and a local reduction, returning only its answer to the driver program.

###Using Spark in code
Spark relies a lot on passing functions in driver code which could be used on cluster.
* Lambda Functions
* Pass function name
* Member function of a class

###Scope and life cycle of variables and methods

    counter = 0
    rdd = sc.parallelize(data)

    # Wrong: Don't do this!!
    def increment_counter(x):
       global counter
       counter += x
    rdd.foreach(increment_counter)

    print("Counter value: ", counter)

* The variables within the closure sent to each executor are now copies and thus, when counter is referenced within the foreach function, it’s no longer the counter on the driver node. 
* There is still a counter in the memory of the driver node but this is no longer visible to the executors.

##Alarm : rdd.foreach(println). What is the expected output ?

###collect
* Being data to driver from executors.
* Use take(n) instead.



