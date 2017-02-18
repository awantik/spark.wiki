##Overview
* Spark application consists of a driver program that runs the user's main function and executes various parallel operations on a cluster
* The main abstraction Spark provides is a resilient distributed dataset (RDD), which is a collection of elements partitioned across the nodes of the cluster that can be operated on in parallel. 
* RDDs are created by starting with a file in the Hadoop file system (or any other Hadoop-supported file system), or an existing collection in the driver program, and transforming it.
* Users may also ask Spark to persist an RDD in memory, allowing it to be reused efficiently across parallel operations. 
* RDDs automatically recover from node failures.

###Linking
Import some Spark classes into your program. Add the following line:
> from pyspark import SparkContext, SparkConf

###Initializing Spark
The first thing a Spark program must do is to create a SparkContext object, which tells Spark how to access a cluster. To create a SparkContext you first need to build a SparkConf object that contains information about your application.

> conf = SparkConf().setAppName(appName).setMaster(master)
> sc = SparkContext(conf=conf)

The appName parameter is a name for your application to show on the cluster UI. master is a Spark, Mesos or YARN cluster URL, or a special “local” string to run in local mode. In practice, when running on a cluster, you will not want to hardcode master in the program, but rather launch the application with spark-submit and receive it there. However, for local testing and unit tests, you can pass “local” to run Spark in-process.