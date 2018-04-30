# Apache Atlas using the v2 Rest API

Data governance is an important paradigm especially for the department which handles data. A data governance helps answer questions like:
* Which sources are feeding data ?
* What is the data schema of these sources ?
* Which process reads the data and how is it transformed ?
* When was the data last updated ?
* Can we classify the data as privacy, public etc ?
* Based on classification can we know which users and processes are accessing private data ?
...

Data governance is thus knowing such metadata of data and then taking appropriate actions. Actions could be simple as answering the above questionnaires or complex like defining access policy on confidential data set, so that only specific users/groups can view it.

You could say ,yeah we are doing this already by via wiki, excel and word docs. That’s a start but such doc fails to give a complete end to end pic. Such medium if not updated and continuously contributed, would be out of synch of what is happening with your data in your environment.

## Apache Atlas

Enter Apache Atlas. it is a data governance tool ,which facilitates in gathering metadata information of data and processes and maintaining it. Unlike excel and wiki docs, it has functioning components which can monitor your process , data -store, files and updates its metadata repository.

It provides functionality such as notifying systems if there is a entities get updated with new columns or dropped. In combination with Apache ranger, it can be used to define access policies for users and processes.

Apache Atlas is not just for hadoop environment, it could be integrated in other environments too. However certain functionalities could be limited.

## Overview
In this write up, my plan is not so much to explain the architecture,solution etc of Apache atlas. For this I would rather that you visit the Apache atlas documentation at Apache Atlas 0.8 doc

What I would like to do in this write up is to walk you thru the process of defining metadata in Apache atlas using the REST API v2.

I am doing this, as there is currently very minimal documentation/example on the format of the request json. For this write up, I am using atlas v0.8.

## Hypothetical scenario

The following is a very crude simple scenario of a data ingestion process.

A source system (news site scraper) uploads a csv data file to your landing zone. You have a python process that read the file , formats it to a json format and publishes the record to Kafka topic. A streaming process consumes the message from the topic , enriches with some data and stores into a data (Hbase).

![Image of Flow](https://github.com/venkatra/atlas-v2/blob/master/images/image12.png)

In the example, it’s assumed that atlas hook for storm, Hbase is not configured. I am not going to show actual code of these artifacts (python script, storm code etc..); I am demonstrating what you would need to do define these into Atlas.

## Basics
For the purpose of this write up I am using the rest v2 endpoints.The documentation for rest API endpoint is at: Apache REST API v2

From the apache doc: A ‘Type’ in Atlas is a definition of how a particular type of metadata objects are stored and accessed. A type represents one or a collection of attributes that define the properties for the metadata object.

From a developers view; a type is analogous to a class definition. Example

- Type : Kafka_topic :
  *  Broker
  *  Topic name
  *  Topic configuration
  *  Key schema
  *  Value schema


- Type : Data_File
  *  File name pattern
  *  Directory
  *  Server
  *  Format
  *  Data schema

An entity is an instance of a Type, analogy is object from the oops world.

- Type : Kafka_topic : new_topic
  * Broker => analytics_topics_broker
  * Topic name => news_topic

- Topic configuration
  * Key schema => Id , String
  * Value schema => Id ,String
  * Url => String
  * Headline => String

Refer to the above concepts [TypeSystem doc](https://atlas.apache.org/0.8.0-incubating/TypeSystem.html)

## Interacting with Atlas
For the solutions that we are defining in atlas; we are going to be defining the following:
Type definition
- Node:
  * File
  * Python script
  * Kafka topic with schema definition
- Entities:
  * DataFile
  * Kafka topic
  * Hbase table
- Process:
  * Python script
  * Storm topology

## REST endpoint
To interact with the Atlas REST V2 endpoint, I am going to be using curl. Here is  a below sample interaction which is used to get the entire type definitions in Atlas
```
ATLAS_BASE_URL=https://myatlas-server:21443/api/atlas/v2

curl -negotiate -u venkat -X GET -H 'Content-Type: application/json' -H 'Accept: application/json' "$ATLAS_BASE_URL/types/typedefs"
```
*NOTE : my atlas was kerberos protected; hence the negotiate flag was used.*

I am defining multiple definitions on a single request; for this I am using the bulk api. For submitting types/definitions in bulk; we wrap various definition inside an array element. For example, to define multiple entities at the same time

```
{
 “entityDefs” : [ …

  ]
}
```
### Type definition : node
In our solution, we want to represent a server where files will be uploaded by the source system. The server is also the machine where our python script would execute. Out-of-the-box, Atlas does not have a type definition representing a server. Hence we are defining the type entity for server.

I would also like to classify these servers for various context ex: landing zone, worker nodes etc. The server being an infrastructure component inherits from the “infrastructure” type. Inheritance is defined for the key “superTypes”.

The request json is stored in the file [typedef-node.json](https://github.com/venkatra/atlas-v2/blob/master/typedef-node.json). We invoke the REST endpoint as below:
```
curl -negotiate -u venkat -X POST -H 'Content-Type: application/json' -H 'Accept: application/json' "$ATLAS_BASE_URL/types/typedefs" -d "@./typedef-node.json”
```
On successful response; you could query the type definition response and you can see the definition in the response as shown below:

![Response Image](https://github.com/venkatra/atlas-v2/blob/master/images/image16.png)
![Response Image](https://github.com/venkatra/atlas-v2/blob/master/images/image10.png)

You could now find the tags in the ATLAS gui; below is a screenshot:

![screenshot](https://github.com/venkatra/atlas-v2/blob/master/images/image2.png)

### Type definition : file
In our solution, we want to represent a data file, which is the file the source system uploads. The data file is uploaded to a specific server under a specific directory. The data follows a specific schema. Out-of-the-box, Atlas does not have a type definition representing a file. Hence we are defining the type entity for data file.

Just to demonstrate; i have type defined the schema as a structure “schema_col” element. Also I defined classification tags using which we can tag the data file, these are defined under the “classificationDefs” elements.

The entity definition “DataFile” is the type definition for the file type. Since the file holds the data; it inherits the functionality of “DataSet”.The request json is stored in the file [typedef-file.json](https://github.com/venkatra/atlas-v2/blob/master/typedef-file.json). We invoke the REST endpoint as below:
```
curl -negotiate -u venkat -X POST -H 'Content-Type: application/json' -H 'Accept: application/json' "$ATLAS_BASE_URL/types/typedefs" -d "@./typedef-file.json”
```
On successful response; you could query the type definitions and you can see the definition in the response. Also you could find the type definition in Atlas GUI too:

![Response Image](https://github.com/venkatra/atlas-v2/blob/master/images/image7.png)
![Response Image](https://github.com/venkatra/atlas-v2/blob/master/images/image3.png)

### Type definition : kafka topic with schema
In our solution, we want are using kafka. Out-of-box definition for kafka does exist, however it does not have facility to define the schema for the topic key and topic value. Yes you could argue that for this schema registry is the appropriate solution, but I would want to facilitate this in Atlas itself, imagine that you don’t have a schema registry.

Also to demonstrate that you can extend an entity that is defined in Atlas; we are using this example. The type “kafka_topic_and_schema” extends from “kafka_topic” type.

For defining the message schema ; i have declared a type definition "kafka_value_message_schema". This is done unlike the struct definition found in “data-file” type. Reason is that you can now mark/tag individual field during entity definition.The type definition is stored in the file [typedef-kafka_with_schema.json](https://github.com/venkatra/atlas-v2/blob/master/typedef-kafka_with_schema.json). We invoke the REST endpoint as below:

```
curl -negotiate -u venkat -X POST -H 'Content-Type: application/json' -H 'Accept: application/json' "$ATLAS_BASE_URL/types/typedefs" -d "@./typedef-kafka_with_schema.json”
```

### Type definition : python
In our solution, we want to represent a python script, which will ingest the data from the data file into the kafka topic. The script executes in a specific server. Out-of-the-box, Atlas does not have a type definition representing a python script. Hence we are defining the type entity for python script.

The entity definition “python_script” is the type definition for the python script. Since this is a process; it inherits the functionality of “Process”.

The request json is stored in the file [typedef-python_process.json](https://github.com/venkatra/atlas-v2/blob/master/typedef-python_process.json). We invoke the REST endpoint as below:

```
curl -negotiate -u venkat -X POST -H 'Content-Type: application/json' -H 'Accept: application/json' "$ATLAS_BASE_URL/types/typedefs" -d "@./typedef-python_process.json”
```

On successful response; you could query the type definitions and you can see the definition in the response. With that we now move onto defining entities, which as i had mentioned earlier; are instances of types that we defined.

### Entity : server
I am now defining servers for landing-zone and storm node. I am also classifying the landing zone server using the “classifications” element.

The request json is stored in the file [infrastructure-entities.json](https://github.com/venkatra/atlas-v2/blob/master/infrastructure-entities.json). We invoke the REST endpoint as below:

```
curl -negotiate -u venkat -X POST -H 'Content-Type: application/json' -H 'Accept: application/json' "$ATLAS_BASE_URL/entity/bulk" -d "@./infrastructure-entities.json”
```
On successful response; you can see the entities via the Atlas GUI, as in the below screenshot.

![](https://github.com/venkatra/atlas-v2/blob/master/images/image9.png)

You can find the finer details, as seen in the screenshot:

![](https://github.com/venkatra/atlas-v2/blob/master/images/image14.png)

The classifications displays under the “Tag” tab:

![](https://github.com/venkatra/atlas-v2/blob/master/images/image4.png)

The Audit tab displays; when the entity was created, updated last:

![](https://github.com/venkatra/atlas-v2/blob/master/images/image6.png)

### DataSet Entities
In this section, I am defining multiple entities which holds data. In our solution; these are data-file, kafka-topics and the hbase table.

#### _Referring to previously defined entities_
The data file has “server” attribute which would need to be refer to previously configured “landing_zone_server_1”. By default the REST api prefers to have such reference via the “guid”. The guid is something that Atlas assigns, while creating the entities. This is ok; when defining these entities via Atlas GUI; but not friendly via the script. To handle this, we first define the “referredEntities” map in the request.  On this map we give an invalid guid, but set the attributes which would match the exact entity.

```
"referredEntities": {
"-100": {
      "guid": "-100",
      "typeName": "server",
      "attributes": {
        "qualifiedName": "landing_zone_server_1@dev",
        ...
      }
```
On the data-file entity itself we set the server to the key, as below:
```
{
 "typeName": "DataFile",
 ...
 "server" : {"guid": -100,"typeName": "server"},
 ...
}
```

#### _Referring to entities defined in the same json_
In cases where the entity is defined as part of the same request, we cannot use the “referredEntities” dictionaries. In this case, we have to set a random guid (which has to be negative) and use this as needed. An example for this is definition for hbase_table. The hbase table is being referred in hbase_column_family.

```
{
 "typeName": "hbase_table",
 "createdBy": "ingestors",
 "guid":-110 ,
 ...
},
{
 "typeName": "hbase_column_family",
 "createdBy": "ingestors",
 "guid":-111,
 ...
 "table":{ "qualifiedName":"news:news_from_reuters" ,"guid":-110 ,"typeName": "hbase_table"}
}
```
You would also find similar example with kafka_topic_and_schema & kafka_value_message_schema entities.The request json is stored in the file [news-ingestion-dataset.json](https://github.com/venkatra/atlas-v2/blob/master/news-ingestion-dataset.json). We invoke the REST endpoint as below:
```
curl -negotiate -u venkat -X POST -H 'Content-Type: application/json' -H 'Accept: application/json' "$ATLAS_BASE_URL/entity/bulk" -d "@./news-ingestion-dataset.json”
```
On successful response; you can see the entities via the Atlas GUI, as in the below screenshot. The data file entity:

![screenshot](https://github.com/venkatra/atlas-v2/blob/master/images/image13.png)

The details of the data file entity

![screenshot](https://github.com/venkatra/atlas-v2/blob/master/images/image1.png)
![screenshot](https://github.com/venkatra/atlas-v2/blob/master/images/image11.png)

Note the lineage is empty, as there is currently no lineage defined yet. The kafka topic entity is below:

![screenshot](https://github.com/venkatra/atlas-v2/blob/master/images/image8.png)

Note that each field (ex: id, url etc..) is an entity, this is not the same as found the data-file entity. I'll let you to explore the hbase table definitions in the Atlas GUI.

### Process Entities
In this section, I am defining multiple process entities which provides the interconnection/lineage between the defined datasets. In our solution; these are python-script and storm-topology.

The request json is stored in the file [news-ingestion-process.json](https://github.com/venkatra/atlas-v2/blob/master/news-ingestion-process.json). As explained in the previous section, the dataset entities are referred in the request via the “referredEntities” map. We invoke the REST endpoint as below:
```
curl -negotiate -u venkat -X POST -H 'Content-Type: application/json' -H 'Accept: application/json' "$ATLAS_BASE_URL/entity/bulk" -d "@./news-ingestion-process.json”
```
_WARNING :- i have purposefully set an easter egg in the request json. Find it ;-) _

On successful response; you can now see the lineage in the Atlas GUI, by looking at the data file:

![screenshot](https://github.com/venkatra/atlas-v2/blob/master/images/image5.png)

Out of my own further explorations , just to mess it up; i defined and updated entities and processes and defined a complex process evolution like below:

![screenshot](https://github.com/venkatra/atlas-v2/blob/master/images/image15.png)

### Retrospective

What was demonstrated is just a tiny bit of interaction with Atlas via its REST endpoint. Similar interactions can be done via its specific Kafka topic too.

Atlas does not really validate if there is a server, directory, Hbase table etc.. it just takes the data definition and stores it in the repository.

You could also reflect that’s a lot of typing and now my data-analyst have to understand these jsons etc.. Well this interaction with Atlas (in my perspective ) is to be done by a devops. Also if there are hooks then they should ideally create the entities without ever creating a json.For ex hive, hdfs entities gets defined in Atlas with no interactions.

Yes it’s true that the above exercise is a static definition and does not change the flow as data/process as it evolves. To support this functionality, we would need to configure hooks. you can also develop custom hook, which then can interact with Atlas.

Atlas is evolving and more type definitions are being added in future releases too. In case atlas upgrade is not in your current immediate roadmap, this example can be used as an experiment to test out in your current atlas implementation.

Functionalities such as tagging/ classification, user policies were not demonstrated here,well that’s next steps.....
