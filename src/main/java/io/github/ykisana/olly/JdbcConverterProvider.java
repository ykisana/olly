package io.github.ykisana.olly;

import java.util.List;

public interface JdbcConverterProvider {
  List<?> converters();
}
