package io.github.aspen_ddp.amoebas3

import io.github.aspen_ddp.aspen.client.{AspenTypeProvider, RegisteredTypeFactory}

/** amoebas3's types for Aspen hosts started with `aspen host --load-jars`, which find this class through ServiceLoader
  * (META-INF/services/io.github.aspen_ddp.aspen.client.AspenTypeProvider)
  */
class AmoebaS3TypeProvider extends AspenTypeProvider:
  def factories: List[RegisteredTypeFactory] = StaticTypeRegistry.factories
