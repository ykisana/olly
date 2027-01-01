package io.github.ykisana.olly.room.state;

class InMemoryRoomStateStoreTests extends RoomStateStoreContract {
  @Override
  protected RoomStateStore createRoomStateStore() {
    return new InMemoryRoomStateStore();
  }
}
