package io.github.ykisana.olly.voting.tally;

class InMemoryTallyViewTests extends TallyViewContract {

  @Override
  protected TallyView createTallyView() {
    return new InMemoryTallyView();
  }
}
