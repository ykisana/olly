package io.github.ykisana.olly;

import io.micrometer.observation.ObservationPredicate;
import io.micrometer.tracing.Tracer;
import org.springframework.beans.factory.ObjectProvider;
import org.springframework.context.annotation.Bean;
import org.springframework.context.annotation.Configuration;
import org.springframework.modulith.observability.ModulithContext;

@Configuration(proxyBeanMethods = false)
class TracingConfiguration {

  /**
   * Adds calls into a module to traces, but doesn't start a trace for one. Background work makes
   * many of them a second, and their traces would crowd out those of requests.
   */
  @Bean
  ObservationPredicate noTracesOfSingleModuleCalls(ObjectProvider<Tracer> tracer) {
    return (_, context) ->
        !(context instanceof ModulithContext) || tracer.getObject().currentSpan() != null;
  }
}
