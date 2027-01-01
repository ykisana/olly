package io.github.ykisana.olly.realtime.pubsub;

class InMemoryPubSubTests extends PubSubContract {

  @Override
  protected PubSub createPubSub() {
    return new InMemoryPubSub();
  }
}
