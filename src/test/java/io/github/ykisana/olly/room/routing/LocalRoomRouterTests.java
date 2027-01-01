package io.github.ykisana.olly.room.routing;

class LocalRoomRouterTests extends RoomRouterContract {
  @Override
  protected RoomRouter createRoomRouter() {
    return new LocalRoomRouter();
  }
}
