# Overview
## Brod supervision (and process link) tree.

![](https://cloud.githubusercontent.com/assets/164324/19621338/0b53ccbe-9890-11e6-9142-432a3a87bcc7.jpg)

# Consumers
`brod_consumer` is essentially a poller, constantly asking for more data from the partition leader.

By subscribing to `brod_consumer` a process should receive the polled message sets (not individual messages) into its mailbox.

In brod, we have so far implemented two different subscribers (`brod_topic_subscriber` and `brod_group_subscriber`), hopefully to fulfil most of the common use cases.

For maximum flexibility, an application may implement its own per-partition subscriber.

Below diagrams illustrate how subscriber processes may organized

## User's per-partition subscriber
![](https://cloud.githubusercontent.com/assets/164324/19621677/5e469350-9897-11e6-8c8e-8a6a4f723f73.jpg)

This gives the best flexibility as the per-partition subscribers work directly with per-partition pollers.

The messages are delivered to subscribers in message sets, not individual messages, (however the subscribers are allowed to ack individual offsets).

## bord_topic_subscriber
![](https://cloud.githubusercontent.com/assets/164324/19621951/41e1d75e-989e-11e6-9bc2-49fe814d3020.jpg)

`brod_topic_subscriber` provides the easiest way to receive and process all messages from all partitions of a given topic.

Users may choose to implement the behaviour callbacks in a module,
or simply provide an anonymous callback function to have the individual messages processed.

## brod_group_subscriber
![](https://cloud.githubusercontent.com/assets/164324/19621956/59d76a9a-989e-11e6-9633-a0bc677e06f3.jpg)

Similar to `brod_topic_subscriber` the behaviour callbacks should be implemented to process individual messages.

It is started by giving a set of topics, some (maybe none, or maybe all) of the partitions in the topic set should be assigned to it for subscription.

Users may also choose to implement the `brod_group_member` behaviour (callbacks for `brod_group_coordinator`) for a different group subscriber (e.g. spawn one subscriber per partition). see [brucke](https://github.com/klarna/brucke) for example.