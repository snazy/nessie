/*
 * Copyright (C) 2024 Dremio
 *
 * Licensed under the Apache License, Version 2.0 (the "License");
 * you may not use this file except in compliance with the License.
 * You may obtain a copy of the License at
 *
 * http://www.apache.org/licenses/LICENSE-2.0
 *
 * Unless required by applicable law or agreed to in writing, software
 * distributed under the License is distributed on an "AS IS" BASIS,
 * WITHOUT WARRANTIES OR CONDITIONS OF ANY KIND, either express or implied.
 * See the License for the specific language governing permissions and
 * limitations under the License.
 */
package org.projectnessie.events.ri.messaging.config;

import io.quarkus.jackson.JsonMapperBuilderCustomizer;
import io.quarkus.runtime.Startup;
import jakarta.inject.Singleton;
import tools.jackson.databind.MapperFeature;
import tools.jackson.databind.json.JsonMapper;

@Startup
@Singleton
public class EventsJsonMapperBuilderCustomizer implements JsonMapperBuilderCustomizer {
  @Override
  public void customize(JsonMapper.Builder builder) {
    builder.findAndAddModules(); // to register JDK8 module
    // Jackson 3 excludes properties without @JsonView when (de)serializing with a view, Nessie's
    // model relies on the Jackson 2 behavior.
    builder.enable(MapperFeature.DEFAULT_VIEW_INCLUSION);
  }
}
