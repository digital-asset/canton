// Copyright (c) 2026 Digital Asset (Switzerland) GmbH and/or its affiliates. All rights reserved.
// SPDX-License-Identifier: Apache-2.0

package com.digitalasset.canton.platform.store.dao

import com.digitalasset.canton.ledger.api.{
  ContractIdFilter,
  ContractIdFilters,
  CumulativeFilter,
  EventFormat,
  InterfaceFilter,
  TemplateFilter,
  TemplateWildcardFilter,
}
import com.digitalasset.canton.platform.store.dao.EventProjectionProperties.{
  ContractIdProjections,
  Projection,
}
import com.digitalasset.canton.platform.store.dao.EventProjectionPropertiesSpec.Scope
import com.digitalasset.daml.lf.crypto.Hash
import com.digitalasset.daml.lf.data.Ref
import com.digitalasset.daml.lf.data.Ref.{
  FullIdentifier,
  Identifier,
  IdentifierConverter,
  NameTypeConRef,
  Party,
}
import com.digitalasset.daml.lf.value.Value.ContractId
import org.scalatest.flatspec.AnyFlatSpec
import org.scalatest.matchers.should.Matchers

class EventProjectionPropertiesSpec extends AnyFlatSpec with Matchers {
  behavior of "EventProjectionProperties"

  it should "propagate verbose flag" in new Scope {
    EventProjectionProperties(
      eventFormat = noFilter.copy(verbose = true),
      interfaceImplementedBy = noInterface,
      resolveTypeConRef = noTemplatesForPackageName,
    ).verbose shouldBe true
    EventProjectionProperties(
      eventFormat = noFilter.copy(verbose = false),
      interfaceImplementedBy = noInterface,
      resolveTypeConRef = noTemplatesForPackageName,
    ).verbose shouldBe false
  }

  it should "project nothing in case of empty filters" in new Scope {
    EventProjectionProperties(
      eventFormat = noFilter.copy(verbose = true),
      interfaceImplementedBy = noInterface,
      resolveTypeConRef = noTemplatesForPackageName,
    )
      .render(Set(party), id) shouldBe Projection(Set.empty, false)
  }

  it should "project nothing in case of not matching template filter" in new Scope {
    EventProjectionProperties(
      eventFormat = templateWildcardFilter(),
      interfaceImplementedBy = interfaceImpl,
      resolveTypeConRef = noTemplatesForPackageName,
    )
      .render(Set(party), id) shouldBe Projection(Set.empty, false)

    EventProjectionProperties(
      eventFormat = templateWildcardPartyWildcardFilter(),
      interfaceImplementedBy = interfaceImpl,
      resolveTypeConRef = noTemplatesForPackageName,
    )
      .render(Set(party), id) shouldBe Projection(Set.empty, false)
  }

  behavior of "projecting interfaces"

  projectingInterfacesTests(withPartyWildcard = false)
  projectingInterfacesTests(withPartyWildcard = true)

  behavior of "projecting created_event_blob"

  projectingBlobTests(withPartyWildcard = false)
  projectingBlobTests(withPartyWildcard = true)

  it should "project created_event_blob for everything if set as default" in new Scope {
    private val transactionFilter = EventFormat(
      filtersByParty = Map(
        party ->
          CumulativeFilter(
            templateFilters = Set(TemplateFilter(template1, false)),
            interfaceFilters = Set.empty,
            templateWildcardFilter = None,
          ),
        party2 ->
          CumulativeFilter(
            templateFilters = Set.empty,
            interfaceFilters = Set(
              InterfaceFilter(
                iface1.toNameTypeConRef,
                false,
                includeCreatedEventBlob = false,
              )
            ),
            templateWildcardFilter = None,
          ),
        party3 -> CumulativeFilter.templateWildcardFilter(),
      ),
      filtersForAnyParty = Some(CumulativeFilter.templateWildcardFilter(true)),
      verbose = true,
      filtersByContractId = None,
    )
    val testee = EventProjectionProperties(
      eventFormat = transactionFilter,
      interfaceImplementedBy = interfaceImpl,
      resolveTypeConRef = noTemplatesForPackageName,
    )
    testee.render(Set(party), template1).createdEventBlob shouldBe true
    testee.render(Set(party2), template1).createdEventBlob shouldBe true
    testee.render(Set(party3), template1).createdEventBlob shouldBe true
  }

  behavior of "combining projections"

  it should "project created_event_blob and contractArguments in case of match by interface, template-id and" +
    "package-name-scoped template when interface filters are defined with party-wildcard and template filters by party" in new Scope {
      private val templateFilters =
        CumulativeFilter(
          templateFilters = Set(
            template1Filter.copy(includeCreatedEventBlob = true),
            TemplateFilter(packageNameScopedTemplate, includeCreatedEventBlob = false),
          ),
          interfaceFilters = Set.empty,
          templateWildcardFilter = None,
        )
      private val interfaceFilters =
        CumulativeFilter(
          templateFilters = Set.empty,
          interfaceFilters = Set(
            InterfaceFilter(
              interfaceTypeRef = iface1Ref,
              includeView = false,
              includeCreatedEventBlob = true,
            )
          ),
          templateWildcardFilter = None,
        )

      private val transactionFilter =
        EventFormat(
          filtersByParty = Map(party -> templateFilters),
          filtersForAnyParty = Some(interfaceFilters),
          verbose = true,
          filtersByContractId = None,
        )

      private val eventProjectionProperties = EventProjectionProperties(
        eventFormat = transactionFilter,
        interfaceImplementedBy = interfaceImpl,
        templatesForPackageName,
      )

      eventProjectionProperties.render(
        Set(party),
        template1,
      ) shouldBe Projection(
        interfaces = Set.empty,
        createdEventBlob = true,
      )

      // createdEventBlob enabled as it's matched by the package-id scoped template filter for template1 with createdEventBlob = true
      // which internally translates to package-name which is the same with that of template2
      eventProjectionProperties.render(Set(party), template2) shouldBe Projection(
        interfaces = Set.empty,
        createdEventBlob = true,
      )
    }

  it should "project created_event_blob and contractArguments in case of match by interface, template-id and" +
    "package-name-scoped template when template filters are defined with party-wildcard and interface filters by party" in new Scope {
      private val templateFilters =
        CumulativeFilter(
          templateFilters = Set(
            template1Filter.copy(includeCreatedEventBlob = true),
            TemplateFilter(packageNameScopedTemplate, includeCreatedEventBlob = false),
          ),
          interfaceFilters = Set.empty,
          templateWildcardFilter = None,
        )
      private val interfaceFilters =
        CumulativeFilter(
          templateFilters = Set.empty,
          interfaceFilters = Set(
            InterfaceFilter(
              interfaceTypeRef = iface1Ref,
              includeView = false,
              includeCreatedEventBlob = true,
            )
          ),
          templateWildcardFilter = None,
        )
      private val transactionFilter =
        EventFormat(
          filtersByParty = Map(party -> interfaceFilters),
          filtersForAnyParty = Some(templateFilters),
          verbose = true,
          filtersByContractId = None,
        )

      private val eventProjectionProperties = EventProjectionProperties(
        eventFormat = transactionFilter,
        interfaceImplementedBy = interfaceImpl,
        templatesForPackageName,
      )

      eventProjectionProperties.render(
        Set(party),
        template1,
      ) shouldBe Projection(
        interfaces = Set.empty,
        createdEventBlob = true,
      )

      // createdEventBlob enabled as it's matched by the package-id scoped template filter for template1 with createdEventBlob = true
      // which internally translates to package-name which is the same with that of template2
      eventProjectionProperties.render(Set(party), template2) shouldBe Projection(
        interfaces = Set.empty,
        createdEventBlob = true,
      )
    }

  it should "project created_event_blob and interface in case of match by interface and template when filters exist in party-wildcard and by party" in new Scope {
    private val templateFilters =
      CumulativeFilter(
        templateFilters = Set(
          template1Filter.copy(includeCreatedEventBlob = true)
        ),
        interfaceFilters = Set.empty,
        templateWildcardFilter = None,
      )
    private val interfaceFilters =
      CumulativeFilter(
        templateFilters = Set.empty,
        interfaceFilters = Set(
          InterfaceFilter(
            interfaceTypeRef = iface1Ref,
            includeView = true,
            includeCreatedEventBlob = false,
          )
        ),
        templateWildcardFilter = None,
      )

    private val transactionFilter =
      EventFormat(
        filtersByParty = Map(party -> templateFilters),
        filtersForAnyParty = Some(interfaceFilters),
        verbose = true,
        filtersByContractId = None,
      )
    private val transactionFilterSwapped =
      EventFormat(
        filtersByParty = Map(party -> interfaceFilters),
        filtersForAnyParty = Some(templateFilters),
        verbose = true,
        filtersByContractId = None,
      )

    private val eventProjectionProperties = EventProjectionProperties(
      eventFormat = transactionFilter,
      interfaceImplementedBy = interfaceImpl,
      templatesForPackageName,
    )
    private val eventProjectionPropertiesSwapped = EventProjectionProperties(
      eventFormat = transactionFilterSwapped,
      interfaceImplementedBy = interfaceImpl,
      templatesForPackageName,
    )

    eventProjectionProperties.render(Set(party), template1) shouldBe Projection(
      interfaces = Set(iface1),
      createdEventBlob = true,
    )
    eventProjectionPropertiesSwapped.render(Set(party), template1) shouldBe Projection(
      interfaces = Set(iface1),
      createdEventBlob = true,
    )
  }

  behavior of "ContractIdProjections"

  it should "compute interface implementors for interfaces referenced in projections" in new Scope {
    contractIdProjections.interfaceImplementors shouldBe Map(
      iface1 -> Set(template1),
      iface2 -> Set(template1, template2, template3),
    )
  }

  it should "not compute any implementors if no interfaces are referenced" in new Scope {
    ContractIdProjections
      .withImplementors(
        projections = Map(cid1 -> Projection(createdEventBlob = true)),
        interfaceImplementedBy = _ => fail("should not be called"),
      )
      .interfaceImplementors shouldBe Map.empty
  }

  it should "render nothing for a contract id without projection" in new Scope {
    contractIdProjections.render(template1, cid4) shouldBe None
  }

  it should "render the projection of the contract id" in new Scope {
    contractIdProjections.render(template1, cid3) shouldBe Some(
      Projection(Set.empty, createdEventBlob = true)
    )
    contractIdProjections.render(template1, cid2) shouldBe Some(
      Projection(Set(iface1, iface2), createdEventBlob = true)
    )
  }

  it should "only render the interfaces implemented by the template" in new Scope {
    contractIdProjections.render(template3, cid1) shouldBe Some(
      Projection(Set.empty, createdEventBlob = false)
    )
    contractIdProjections.render(template3, cid2) shouldBe Some(
      Projection(Set(iface2), createdEventBlob = true)
    )
    contractIdProjections.render(id, cid2) shouldBe Some(
      Projection(Set.empty, createdEventBlob = true)
    )
  }

  it should "distinguish interfaces with the same name and package name but different package ids" in new Scope {
    private val ifaceV1: FullIdentifier = Identifier
      .assertFromString("IfacePackageIdV1:ModuleName:ifaceVersioned")
      .toFullIdentifier(packageRefName.name)
    private val ifaceV2: FullIdentifier = Identifier
      .assertFromString("IfacePackageIdV2:ModuleName:ifaceVersioned")
      .toFullIdentifier(packageRefName.name)
    // sanity check: both versions resolve to the same package-name scoped reference
    ifaceV1.toNameTypeConRef shouldBe ifaceV2.toNameTypeConRef
    ifaceV1 should not be ifaceV2

    private val projections = ContractIdProjections.withImplementors(
      projections = Map(
        cid1 -> Projection(interfaces = Set(ifaceV1)),
        cid2 -> Projection(interfaces = Set(ifaceV2)),
        cid3 -> Projection(interfaces = Set(ifaceV1, ifaceV2), createdEventBlob = true),
      ),
      interfaceImplementedBy = {
        case `ifaceV1` => Set(template1Full)
        case `ifaceV2` => Set(template3Full)
        case _ => Set.empty
      },
    )

    projections.interfaceImplementors shouldBe Map(
      ifaceV1 -> Set(template1),
      ifaceV2 -> Set(template3),
    )

    // template1 implements only ifaceV1
    projections.render(template1, cid1) shouldBe Some(Projection(Set(ifaceV1)))
    projections.render(template1, cid2) shouldBe Some(Projection(Set.empty))
    projections.render(template1, cid3) shouldBe Some(
      Projection(Set(ifaceV1), createdEventBlob = true)
    )

    // template3 implements only ifaceV2
    projections.render(template3, cid1) shouldBe Some(Projection(Set.empty))
    projections.render(template3, cid2) shouldBe Some(Projection(Set(ifaceV2)))
    projections.render(template3, cid3) shouldBe Some(
      Projection(Set(ifaceV2), createdEventBlob = true)
    )

    // a template implementing neither version gets no interfaces
    projections.render(id, cid3) shouldBe Some(Projection(Set.empty, createdEventBlob = true))
  }

  behavior of "projecting by contract id"

  it should "render the same as without contract id if there are no contract id projections" in new Scope {
    private val eventProjectionProperties = EventProjectionProperties(
      eventFormat = templateWildcardFilter(includeCreatedEventBlob = true),
      interfaceImplementedBy = interfaceImpl,
      resolveTypeConRef = noTemplatesForPackageName,
    )
    eventProjectionProperties.render(Set(party), template1, cid1) shouldBe
      eventProjectionProperties.render(Set(party), template1)
    eventProjectionProperties.render(Set(party), template1, cid1) shouldBe Projection(
      Set.empty,
      createdEventBlob = true,
    )
  }

  it should "render the contract id projection when there are no party filters" in new Scope {
    private val eventProjectionProperties = EventProjectionProperties(
      verbose = true,
      contractIdProjections = contractIdProjections,
    )(EventProjectionProperties.UseOriginalViewPackageId)

    eventProjectionProperties.render(Set(party), template1, cid2) shouldBe Projection(
      Set(iface1, iface2),
      createdEventBlob = true,
    )
    eventProjectionProperties.render(Set(party), template3, cid2) shouldBe Projection(
      Set(iface2),
      createdEventBlob = true,
    )
    eventProjectionProperties.render(Set(party), template1, cid4) shouldBe Projection(
      Set.empty,
      createdEventBlob = false,
    )
  }

  behavior of "building contract id projections from the event format"

  it should "have no contract id projections if there are no contract id filters" in new Scope {
    EventProjectionProperties(
      eventFormat = templateWildcardFilter(includeCreatedEventBlob = true),
      interfaceImplementedBy = interfaceImpl,
      resolveTypeConRef = noTemplatesForPackageName,
    ).contractIdProjections shouldBe ContractIdProjections.empty
  }

  it should "build the contract id projections from the contract id filters" in new Scope {
    private val eventProjectionProperties = EventProjectionProperties(
      eventFormat = contractIdFilters(
        ContractIdFilter(cid1, includeCreatedEventBlob = false, Seq(iface1Ref)),
        ContractIdFilter(cid2, includeCreatedEventBlob = true, Seq(iface1Ref, iface2Ref)),
        ContractIdFilter(cid3, includeCreatedEventBlob = true, Seq.empty),
      ),
      interfaceImplementedBy = interfaceImpl,
      resolveTypeConRef = noTemplatesForPackageName,
    )

    eventProjectionProperties.contractIdProjections shouldBe contractIdProjections
    eventProjectionProperties.witnessTemplateProjections shouldBe Map.empty
  }

  it should "render the interface views and created event blob requested by the contract id filters" in new Scope {
    private val eventProjectionProperties = EventProjectionProperties(
      eventFormat = contractIdFilters(
        ContractIdFilter(cid1, includeCreatedEventBlob = true, Seq(iface1Ref, iface2Ref)),
        ContractIdFilter(cid2, includeCreatedEventBlob = false, Seq(iface1Ref)),
      ),
      interfaceImplementedBy = interfaceImpl,
      resolveTypeConRef = noTemplatesForPackageName,
    )

    eventProjectionProperties.render(Set(party), template1, cid1) shouldBe Projection(
      Set(iface1, iface2),
      createdEventBlob = true,
    )
    // iface1 is not implemented by template3
    eventProjectionProperties.render(Set(party), template3, cid1) shouldBe Projection(
      Set(iface2),
      createdEventBlob = true,
    )
    eventProjectionProperties.render(Set(party), template3, cid2) shouldBe Projection(
      Set.empty,
      createdEventBlob = false,
    )
    eventProjectionProperties.render(Set(party), template1, cid3) shouldBe Projection()
  }

  it should "merge the projections of multiple filters for the same contract id" in new Scope {
    private val eventProjectionProperties = EventProjectionProperties(
      eventFormat = contractIdFilters(
        ContractIdFilter(cid1, includeCreatedEventBlob = false, Seq(iface1Ref)),
        ContractIdFilter(cid1, includeCreatedEventBlob = true, Seq(iface2Ref)),
        ContractIdFilter(cid1, includeCreatedEventBlob = false, Seq.empty),
      ),
      interfaceImplementedBy = interfaceImpl,
      resolveTypeConRef = noTemplatesForPackageName,
    )

    eventProjectionProperties.contractIdProjections.projections shouldBe Map(
      cid1 -> Projection(Set(iface1, iface2), createdEventBlob = true)
    )
    eventProjectionProperties.render(Set(party), template1, cid1) shouldBe Projection(
      Set(iface1, iface2),
      createdEventBlob = true,
    )
  }

  def projectingInterfacesTests(withPartyWildcard: Boolean) = {
    val details =
      if (withPartyWildcard) " (with party-wildcard filters)" else " (with filters by party)"

    it should "project interface in case of match by interface id and witness" ++ details in new Scope {
      private val filters =
        CumulativeFilter(
          templateFilters = Set.empty,
          interfaceFilters = Set(
            InterfaceFilter(
              iface1Ref,
              includeView = true,
              includeCreatedEventBlob = false,
            )
          ),
          templateWildcardFilter = None,
        )
      private val transactionFilter = withPartyWildcard match {
        case false =>
          EventFormat(
            filtersByParty = Map(party -> filters),
            filtersForAnyParty = None,
            verbose = true,
            filtersByContractId = None,
          )
        case true =>
          EventFormat(
            filtersByParty = Map.empty,
            filtersForAnyParty = Some(filters),
            verbose = true,
            filtersByContractId = None,
          )
      }
      private val eventProjectionProperties = EventProjectionProperties(
        eventFormat = transactionFilter,
        interfaceImplementedBy = interfaceImpl,
        resolveTypeConRef = noTemplatesForPackageName,
      )

      eventProjectionProperties.render(Set(party), template1) shouldBe Projection(
        interfaces = Set(iface1),
        createdEventBlob = false,
      )
      eventProjectionProperties.render(Set(party2), template1) shouldBe Projection(
        interfaces = if (!withPartyWildcard) Set.empty else Set(iface1),
        createdEventBlob = false,
      )
    }

    it should "project interface in case of match by interface id and witness with alwaysPopulateArguments" ++ details in new Scope {
      private val filters =
        CumulativeFilter(
          templateFilters = Set.empty,
          interfaceFilters = Set(
            InterfaceFilter(
              iface1Ref,
              includeView = true,
              includeCreatedEventBlob = false,
            )
          ),
          templateWildcardFilter = None,
        )
      private val transactionFilter = withPartyWildcard match {
        case false =>
          EventFormat(
            filtersByParty = Map(party -> filters),
            filtersForAnyParty = None,
            verbose = true,
            filtersByContractId = None,
          )
        case true =>
          EventFormat(
            filtersByParty = Map.empty,
            filtersForAnyParty = Some(filters),
            verbose = true,
            filtersByContractId = None,
          )
      }
      private val eventProjectionProperties = EventProjectionProperties(
        eventFormat = transactionFilter,
        interfaceImplementedBy = interfaceImpl,
        resolveTypeConRef = noTemplatesForPackageName,
      )

      eventProjectionProperties.render(Set(party), template1) shouldBe Projection(
        interfaces = Set(iface1),
        createdEventBlob = false,
      )
      eventProjectionProperties.render(Set(party2), template1) shouldBe Projection(
        interfaces = if (!withPartyWildcard) Set.empty else Set(iface1),
        createdEventBlob = false,
      )
    }

    it should "not project interface in case of match by interface id but not witness with alwaysPopulateArguments" ++ details in new Scope {
      private val filters =
        CumulativeFilter(
          templateFilters = Set.empty,
          interfaceFilters = Set(
            InterfaceFilter(
              iface1Ref,
              includeView = true,
              includeCreatedEventBlob = false,
            )
          ),
          templateWildcardFilter = None,
        )
      private val transactionFilter = withPartyWildcard match {
        case false =>
          EventFormat(
            filtersByParty = Map(party -> filters),
            filtersForAnyParty = None,
            verbose = true,
            filtersByContractId = None,
          )
        case true =>
          EventFormat(
            filtersByParty = Map.empty,
            filtersForAnyParty = Some(filters),
            verbose = true,
            filtersByContractId = None,
          )
      }
      EventProjectionProperties(
        eventFormat = transactionFilter,
        interfaceImplementedBy = interfaceImpl,
        resolveTypeConRef = noTemplatesForPackageName,
      )
        .render(Set(party2), template1) shouldBe Projection(
        interfaces = if (!withPartyWildcard) Set.empty else Set(iface1),
        createdEventBlob = false,
      )
    }

    it should "project an interface and template in case of match by interface id, template and witness" ++ details in new Scope {
      private val filters =
        CumulativeFilter(
          templateFilters = Set(template1Filter),
          interfaceFilters = Set(
            InterfaceFilter(
              iface1Ref,
              includeView = true,
              includeCreatedEventBlob = false,
            )
          ),
          templateWildcardFilter = None,
        )
      private val transactionFilter = withPartyWildcard match {
        case false =>
          EventFormat(
            filtersByParty = Map(party -> filters),
            filtersForAnyParty = None,
            verbose = true,
            filtersByContractId = None,
          )
        case true =>
          EventFormat(
            filtersByParty = Map.empty,
            filtersForAnyParty = Some(filters),
            verbose = true,
            filtersByContractId = None,
          )
      }
      EventProjectionProperties(
        eventFormat = transactionFilter,
        interfaceImplementedBy = interfaceImpl,
        resolveTypeConRef = noTemplatesForPackageName,
      )
        .render(Set(party), template1) shouldBe Projection(
        interfaces = Set(iface1),
        createdEventBlob = false,
      )
    }

    it should "project an interface and template in case of match by interface id, template and witness with alwaysPopulateArguments" ++ details in new Scope {
      private val filters =
        CumulativeFilter(
          templateFilters = Set(template1Filter),
          interfaceFilters = Set(
            InterfaceFilter(
              iface1Ref,
              includeView = true,
              includeCreatedEventBlob = false,
            )
          ),
          templateWildcardFilter = None,
        )
      private val transactionFilter = withPartyWildcard match {
        case false =>
          EventFormat(
            filtersByParty = Map(party -> filters),
            filtersForAnyParty = None,
            verbose = true,
            filtersByContractId = None,
          )
        case true =>
          EventFormat(
            filtersByParty = Map.empty,
            filtersForAnyParty = Some(filters),
            verbose = true,
            filtersByContractId = None,
          )
      }
      EventProjectionProperties(
        eventFormat = transactionFilter,
        interfaceImplementedBy = interfaceImpl,
        resolveTypeConRef = noTemplatesForPackageName,
      )
        .render(Set(party), template1) shouldBe Projection(
        interfaces = Set(iface1),
        createdEventBlob = false,
      )
    }

    it should "project multiple interfaces in case of match by multiple interface ids and witness" ++ details in new Scope {
      private val filters =
        CumulativeFilter(
          templateFilters = Set.empty,
          interfaceFilters = Set(
            InterfaceFilter(
              iface1Ref,
              includeView = true,
              includeCreatedEventBlob = false,
            ),
            InterfaceFilter(
              iface2Ref,
              includeView = true,
              includeCreatedEventBlob = false,
            ),
          ),
          templateWildcardFilter = None,
        )
      private val transactionFilter = withPartyWildcard match {
        case false =>
          EventFormat(
            filtersByParty = Map(party -> filters),
            filtersForAnyParty = None,
            verbose = true,
            filtersByContractId = None,
          )
        case true =>
          EventFormat(
            filtersByParty = Map.empty,
            filtersForAnyParty = Some(filters),
            verbose = true,
            filtersByContractId = None,
          )
      }

      private val eventProjectionProperties = EventProjectionProperties(
        eventFormat = transactionFilter,
        interfaceImplementedBy = interfaceImpl,
        resolveTypeConRef = noTemplatesForPackageName,
      )
      eventProjectionProperties.render(Set(party), template1) shouldBe Projection(
        interfaces = Set(iface1, iface2),
        createdEventBlob = false,
      )
      eventProjectionProperties.render(Set(party2), template1) shouldBe Projection(
        interfaces = if (!withPartyWildcard) Set.empty else Set(iface1, iface2),
        createdEventBlob = false,
      )
    }

    if (withPartyWildcard) {
      it should "project multiple interfaces in case of match by multiple interface ids and witness when combined with party-wildcard" in new Scope {
        private val filter1 =
          CumulativeFilter(
            templateFilters = Set.empty,
            interfaceFilters = Set(
              InterfaceFilter(
                iface1Ref,
                includeView = true,
                includeCreatedEventBlob = false,
              )
            ),
            templateWildcardFilter = None,
          )
        private val filter2 =
          CumulativeFilter(
            templateFilters = Set.empty,
            interfaceFilters = Set(
              InterfaceFilter(
                iface2Ref,
                includeView = true,
                includeCreatedEventBlob = false,
              )
            ),
            templateWildcardFilter = None,
          )
        private val transactionFilter =
          EventFormat(Map(party -> filter1), Some(filter2), verbose = true, None)
        private val eventProjectionProperties = EventProjectionProperties(
          eventFormat = transactionFilter,
          interfaceImplementedBy = interfaceImpl,
          resolveTypeConRef = noTemplatesForPackageName,
        )
        eventProjectionProperties.render(Set(party), template1) shouldBe Projection(
          Set(iface1, iface2),
          false,
        )
        eventProjectionProperties.render(Set(party2), template1) shouldBe Projection(
          Set(iface2),
          false,
        )
      }
    }

    it should "deduplicate projected interfaces and include the view" ++ details in new Scope {
      private val filter1 =
        CumulativeFilter(
          templateFilters = Set.empty,
          interfaceFilters = Set(
            InterfaceFilter(
              iface1Ref,
              includeView = false,
              includeCreatedEventBlob = false,
            ),
            InterfaceFilter(
              iface2Ref,
              includeView = true,
              includeCreatedEventBlob = false,
            ),
          ),
          templateWildcardFilter = None,
        )
      private val filter2 =
        CumulativeFilter(
          templateFilters = Set.empty,
          interfaceFilters = Set(
            InterfaceFilter(
              iface1Ref,
              includeView = true,
              includeCreatedEventBlob = false,
            ),
            InterfaceFilter(
              iface2Ref,
              includeView = true,
              includeCreatedEventBlob = false,
            ),
          ),
          templateWildcardFilter = None,
        )
      private val transactionFilter = withPartyWildcard match {
        case false =>
          EventFormat(
            filtersByParty = Map(
              party -> filter1,
              party2 -> filter2,
            ),
            filtersForAnyParty = None,
            verbose = true,
            filtersByContractId = None,
          )
        case true =>
          EventFormat(
            filtersByParty = Map(
              party2 -> filter2
            ),
            filtersForAnyParty = Some(filter1),
            verbose = true,
            filtersByContractId = None,
          )
      }

      EventProjectionProperties(
        eventFormat = transactionFilter,
        interfaceImplementedBy = interfaceImpl,
        resolveTypeConRef = noTemplatesForPackageName,
      )
        .render(Set(party, party2), template1) shouldBe Projection(
        Set(iface1, iface2),
        false,
      )
    }

  }

  def projectingBlobTests(withPartyWildcard: Boolean) = {
    val details =
      if (withPartyWildcard) " (with party-wildcard filters)" else " (with filters by party)"

    it should "project created_event_blob in case of match by interface" ++ details in new Scope {
      private val filters =
        CumulativeFilter(
          templateFilters = Set.empty,
          interfaceFilters = Set(
            InterfaceFilter(
              interfaceTypeRef = iface1Ref,
              includeView = false,
              includeCreatedEventBlob = true,
            )
          ),
          templateWildcardFilter = None,
        )
      private val transactionFilter = withPartyWildcard match {
        case false =>
          EventFormat(
            filtersByParty = Map(party -> filters),
            filtersForAnyParty = None,
            verbose = true,
            filtersByContractId = None,
          )
        case true =>
          EventFormat(
            filtersByParty = Map.empty,
            filtersForAnyParty = Some(filters),
            verbose = true,
            filtersByContractId = None,
          )
      }
      private val eventProjectionProperties = EventProjectionProperties(
        eventFormat = transactionFilter,
        interfaceImplementedBy = interfaceImpl,
        resolveTypeConRef = noTemplatesForPackageName,
      )

      eventProjectionProperties.render(
        Set(party),
        template1,
      ) shouldBe Projection(
        interfaces = Set.empty,
        createdEventBlob = true,
      )
      eventProjectionProperties.render(
        Set(party2),
        template1,
      ) shouldBe Projection(
        interfaces = Set.empty,
        createdEventBlob = withPartyWildcard,
      )
    }

    it should "project created_event_blob in case of match by template-wildcard" ++ details in new Scope {
      private val filters =
        CumulativeFilter(
          templateFilters = Set.empty,
          interfaceFilters = Set(
            InterfaceFilter(
              interfaceTypeRef = iface1Ref,
              includeView = false,
              includeCreatedEventBlob = false,
            )
          ),
          templateWildcardFilter = Some(TemplateWildcardFilter(includeCreatedEventBlob = true)),
        )
      private val transactionFilter = withPartyWildcard match {
        case false =>
          EventFormat(
            filtersByParty = Map(party -> filters),
            filtersForAnyParty = None,
            verbose = true,
            filtersByContractId = None,
          )
        case true =>
          EventFormat(
            filtersByParty = Map.empty,
            filtersForAnyParty = Some(filters),
            verbose = true,
            filtersByContractId = None,
          )
      }
      private val eventProjectionProperties = EventProjectionProperties(
        eventFormat = transactionFilter,
        interfaceImplementedBy = interfaceImpl,
        resolveTypeConRef = noTemplatesForPackageName,
      )

      eventProjectionProperties.render(
        Set(party),
        template1,
      ) shouldBe Projection(
        interfaces = Set.empty,
        createdEventBlob = true,
      )
      eventProjectionProperties.render(
        Set(party2),
        template1,
      ) shouldBe Projection(
        interfaces = Set.empty,
        createdEventBlob = withPartyWildcard,
      )
    }

    it should "project created_event_blob in case of match by interface, template-id and package-name-scoped template" ++ details in new Scope {
      private val filters =
        CumulativeFilter(
          templateFilters = Set(
            template1Filter.copy(includeCreatedEventBlob = true),
            TemplateFilter(packageNameScopedTemplate, includeCreatedEventBlob = false),
          ),
          interfaceFilters = Set(
            InterfaceFilter(
              interfaceTypeRef = iface1Ref,
              includeView = false,
              includeCreatedEventBlob = true,
            )
          ),
          templateWildcardFilter = None,
        )
      private val transactionFilter = withPartyWildcard match {
        case false =>
          EventFormat(
            filtersByParty = Map(party -> filters),
            filtersForAnyParty = None,
            verbose = true,
            filtersByContractId = None,
          )
        case true =>
          EventFormat(
            filtersByParty = Map.empty,
            filtersForAnyParty = Some(filters),
            verbose = true,
            filtersByContractId = None,
          )
      }
      private val eventProjectionProperties = EventProjectionProperties(
        eventFormat = transactionFilter,
        interfaceImplementedBy = interfaceImpl,
        templatesForPackageName,
      )

      eventProjectionProperties.render(
        Set(party),
        template1,
      ) shouldBe Projection(
        interfaces = Set.empty,
        createdEventBlob = true,
      )

      // createdEventBlob enabled as it's matched by the package-id scoped template filter with createdEventBlob = true
      // (it internally translates to package-name which is the same with that of template2)
      eventProjectionProperties.render(Set(party), template2) shouldBe Projection(
        interfaces = Set.empty,
        createdEventBlob = true,
      )
    }

    it should "project created_event_blob in case of match by interface and template with include the view" ++ details in new Scope {
      private val filters =
        CumulativeFilter(
          templateFilters = Set(template1Filter.copy(includeCreatedEventBlob = true)),
          interfaceFilters = Set(InterfaceFilter(iface1Ref, true, true)),
          templateWildcardFilter = None,
        )
      private val transactionFilter = withPartyWildcard match {
        case false =>
          EventFormat(
            filtersByParty = Map(party -> filters),
            filtersForAnyParty = None,
            verbose = true,
            filtersByContractId = None,
          )
        case true =>
          EventFormat(
            filtersByParty = Map.empty,
            filtersForAnyParty = Some(filters),
            verbose = true,
            filtersByContractId = None,
          )
      }
      private val eventProjectionProperties = EventProjectionProperties(
        eventFormat = transactionFilter,
        interfaceImplementedBy = interfaceImpl,
        resolveTypeConRef = noTemplatesForPackageName,
      )

      eventProjectionProperties.render(
        Set(party),
        template1,
      ) shouldBe Projection(
        interfaces = Set(iface1),
        createdEventBlob = true,
      )
      eventProjectionProperties.render(
        witnesses = Set(party2),
        templateId = template1,
      ) shouldBe Projection(
        interfaces = if (!withPartyWildcard) Set.empty else Set(iface1),
        createdEventBlob = withPartyWildcard,
      )

    }

    it should "project created_event_blob in case of at least a single interface requesting it" ++ details in new Scope {
      private val filters =
        CumulativeFilter(
          templateFilters = Set.empty,
          interfaceFilters = Set(
            InterfaceFilter(
              iface1Ref,
              false,
              includeCreatedEventBlob = true,
            ),
            InterfaceFilter(
              iface2Ref,
              false,
              includeCreatedEventBlob = false,
            ),
          ),
          templateWildcardFilter = None,
        )
      private val transactionFilter = withPartyWildcard match {
        case false =>
          EventFormat(
            filtersByParty = Map(party -> filters),
            filtersForAnyParty = None,
            verbose = true,
            filtersByContractId = None,
          )
        case true =>
          EventFormat(
            filtersByParty = Map.empty,
            filtersForAnyParty = Some(filters),
            verbose = true,
            filtersByContractId = None,
          )
      }

      EventProjectionProperties(
        eventFormat = transactionFilter,
        interfaceImplementedBy = interfaceImpl,
        resolveTypeConRef = noTemplatesForPackageName,
      ).render(
        Set(party),
        template1,
      ) shouldBe Projection(Set.empty, true)

    }

    it should "project created_event_blob in case of match by interface, template-id (but both without flag enabled) and " +
      "package-name-scoped template (flag enabled)" ++ details in new Scope {
        val template2Filter: TemplateFilter =
          TemplateFilter(template2, includeCreatedEventBlob = false)
        private val filters =
          CumulativeFilter(
            templateFilters = Set(
              template1Filter,
              template2Filter,
              TemplateFilter(packageNameScopedTemplate, includeCreatedEventBlob = true),
            ),
            interfaceFilters = Set(
              InterfaceFilter(iface1Ref, false, false),
              InterfaceFilter(iface2Ref, false, false),
            ),
            templateWildcardFilter = None,
          )
        private val transactionFilter = withPartyWildcard match {
          case false =>
            EventFormat(
              filtersByParty = Map(party -> filters),
              filtersForAnyParty = None,
              verbose = true,
              filtersByContractId = None,
            )
          case true =>
            EventFormat(
              filtersByParty = Map.empty,
              filtersForAnyParty = Some(filters),
              verbose = true,
              filtersByContractId = None,
            )
        }

        private val eventProjectionProperties: EventProjectionProperties =
          EventProjectionProperties(
            eventFormat = transactionFilter,
            interfaceImplementedBy = interfaceImpl,
            resolveTypeConRef = Map(
              template1 -> Set(template1Full),
              template2 -> Set(template2Full),
              iface1Ref -> Set(iface1),
              iface2Ref -> Set(iface2),
              packageNameScopedTemplate -> Set(template2Full),
            ),
          )

        // createdEventBlob enabled as it's matched by the package-named scoped template filter with createdEventBlob = true
        // (template1 internally translates to package-name which is the same with that of template2)
        eventProjectionProperties.render(
          Set(party),
          template1,
        ) shouldBe Projection(Set.empty, true)

        eventProjectionProperties.render(
          Set(party),
          template3,
        ) shouldBe Projection(Set.empty, false)

        // createdEventBlob enabled as it's matched by the package-name scoped template filter with createdEventBlob = true
        eventProjectionProperties.render(Set(party), template2) shouldBe Projection(
          interfaces = Set.empty,
          createdEventBlob = true,
        )
      }

    it should "not project created_event_blob in case of no match by interface" ++ details in new Scope {
      private val filters =
        CumulativeFilter(
          templateFilters = Set.empty,
          interfaceFilters = Set(
            InterfaceFilter(
              iface1Ref,
              false,
              includeCreatedEventBlob = true,
            )
          ),
          templateWildcardFilter = None,
        )
      private val transactionFilter = withPartyWildcard match {
        case false =>
          EventFormat(
            filtersByParty = Map(party -> filters),
            filtersForAnyParty = None,
            verbose = true,
            filtersByContractId = None,
          )
        case true =>
          EventFormat(
            filtersByParty = Map.empty,
            filtersForAnyParty = Some(filters),
            verbose = true,
            filtersByContractId = None,
          )
      }
      EventProjectionProperties(
        eventFormat = transactionFilter,
        interfaceImplementedBy = interfaceImpl,
        resolveTypeConRef = noTemplatesForPackageName,
      ).render(
        Set(party),
        template2,
      ) shouldBe Projection(Set.empty, true)

      EventProjectionProperties(
        eventFormat = transactionFilter,
        interfaceImplementedBy = interfaceImpl,
        resolveTypeConRef = noTemplatesForPackageName,
      ).render(
        Set(party),
        template3,
      ) shouldBe Projection(Set.empty, false)

    }

    it should "project created_event_blob for wildcard templates, if it is specified explicitly via interface filter" ++ details in new Scope {
      private val filters =
        CumulativeFilter(
          templateFilters = Set.empty,
          interfaceFilters = Set(
            InterfaceFilter(
              iface1Ref,
              false,
              includeCreatedEventBlob = true,
            )
          ),
          templateWildcardFilter = None,
        )
      private val transactionFilter = withPartyWildcard match {
        case false =>
          EventFormat(
            filtersByParty = Map(party -> filters),
            filtersForAnyParty = None,
            verbose = true,
            filtersByContractId = None,
          )
        case true =>
          EventFormat(
            filtersByParty = Map.empty,
            filtersForAnyParty = Some(filters),
            verbose = true,
            filtersByContractId = None,
          )
      }

      private val eventProjectionProperties = EventProjectionProperties(
        eventFormat = transactionFilter,
        interfaceImplementedBy = interfaceImpl,
        resolveTypeConRef = noTemplatesForPackageName,
      )
      eventProjectionProperties.render(
        Set(party),
        template1,
      ) shouldBe Projection(Set.empty, true)
      eventProjectionProperties.render(
        Set(party),
        template2,
      ) shouldBe Projection(Set.empty, true)
      eventProjectionProperties.render(
        Set(party),
        template3,
      ) shouldBe Projection(Set.empty, false)
    }

    it should "project created_event_blob for wildcard templates, if it is specified explicitly via template filter" ++ details in new Scope {
      private val filters =
        CumulativeFilter(
          templateFilters = Set(TemplateFilter(template1, true)),
          interfaceFilters = Set.empty,
          templateWildcardFilter = None,
        )
      private val transactionFilter = withPartyWildcard match {
        case false =>
          EventFormat(
            filtersByParty = Map(party -> filters),
            filtersForAnyParty = None,
            verbose = true,
            filtersByContractId = None,
          )
        case true =>
          EventFormat(
            filtersByParty = Map.empty,
            filtersForAnyParty = Some(filters),
            verbose = true,
            filtersByContractId = None,
          )
      }
      private val eventProjectionProperties = EventProjectionProperties(
        eventFormat = transactionFilter,
        interfaceImplementedBy = interfaceImpl,
        resolveTypeConRef = noTemplatesForPackageName,
      )

      eventProjectionProperties.render(
        Set(party),
        template1,
      ) shouldBe Projection(Set.empty, true)
      eventProjectionProperties.render(
        Set(party),
        template2,
      ) shouldBe Projection(Set.empty, true)
      eventProjectionProperties.render(
        Set(party),
        template3,
      ) shouldBe Projection(Set.empty, false)
    }

  }

}
object EventProjectionPropertiesSpec {
  trait Scope {
    val packageRefName = Ref.PackageRef.Name(Ref.PackageName.assertFromString("PackageName"))
    val qualifiedName: Ref.QualifiedName = Ref.QualifiedName.assertFromString("ModuleName:template")
    val packageNameScopedTemplate: Ref.NameTypeConRef =
      Ref.NameTypeConRef(packageRefName, qualifiedName)

    val template1Full: FullIdentifier = Identifier
      .assertFromString("PackageId2:ModuleName:template")
      .toFullIdentifier(packageRefName.name)
    val template1: NameTypeConRef = template1Full.toNameTypeConRef
    val template1Filter: TemplateFilter =
      TemplateFilter(template1, includeCreatedEventBlob = false)
    val template2Full: FullIdentifier = Identifier
      .assertFromString("PackageId1:ModuleName:template")
      .toFullIdentifier(packageRefName.name)
    val template2: NameTypeConRef = template2Full.toNameTypeConRef
    val template3Full: FullIdentifier = Identifier
      .assertFromString("PackageId1:ModuleName:template3")
      .toFullIdentifier(packageRefName.name)
    val template3: NameTypeConRef = template3Full.toNameTypeConRef
    val template3Ref: Ref.TypeConRef = template3Full.toIdentifier.toRef
    val id: NameTypeConRef =
      NameTypeConRef.assertFromString(s"$packageRefName:ModuleName:id")
    val iface1: FullIdentifier = Identifier
      .assertFromString("PackageId:ModuleName:iface1")
      .toFullIdentifier(packageRefName.name)
    val iface1Ref: NameTypeConRef = iface1.toNameTypeConRef
    val iface2: FullIdentifier = Identifier
      .assertFromString("PackageId:ModuleName:iface2")
      .toFullIdentifier(packageRefName.name)
    val iface2Ref: NameTypeConRef = iface2.toNameTypeConRef
    val packageNameScopedIface1 = Ref.NameTypeConRef(packageRefName, iface1.qualifiedName)

    val noInterface: FullIdentifier => Set[FullIdentifier] = _ => Set.empty[FullIdentifier]
    val noTemplatesForPackageName: NameTypeConRef => Set[FullIdentifier] =
      Map(
        template1 -> Set(template1Full),
        template2 -> Set(template2Full),
        template3 -> Set(template3Full),
        iface1Ref -> Set(iface1),
        iface2Ref -> Set(iface2),
      )
    val templatesForPackageName: NameTypeConRef => Set[FullIdentifier] =
      Map(
        template1 -> Set(template1Full),
        template2 -> Set(template2Full),
        iface1Ref -> Set(iface1),
        iface2Ref -> Set(iface2),
        packageNameScopedTemplate -> Set(template1Full, template2Full),
        packageNameScopedIface1 -> Set(iface1),
      )

    val interfaceImpl: FullIdentifier => Set[FullIdentifier] = {
      case `iface1` => Set(template1Full)
      case `iface2` => Set(template1Full, template2Full, template3Full)
      case _ => Set.empty
    }
    val party: Party = Party.assertFromString("party")
    val party2: Party = Party.assertFromString("party2")
    val party3: Party = Party.assertFromString("party3")
    val cid1: ContractId = ContractId.V1(Hash.hashPrivateKey("cid1"))
    val cid2: ContractId = ContractId.V1(Hash.hashPrivateKey("cid2"))
    val cid3: ContractId = ContractId.V1(Hash.hashPrivateKey("cid3"))
    val cid4: ContractId = ContractId.V1(Hash.hashPrivateKey("cid4"))
    lazy val contractIdProjections: ContractIdProjections = ContractIdProjections.withImplementors(
      projections = Map(
        cid1 -> Projection(interfaces = Set(iface1)),
        cid2 -> Projection(interfaces = Set(iface1, iface2), createdEventBlob = true),
        cid3 -> Projection(createdEventBlob = true),
      ),
      interfaceImplementedBy = interfaceImpl,
    )
    def contractIdFilters(filters: ContractIdFilter*): EventFormat = EventFormat(
      filtersByParty = Map.empty,
      filtersForAnyParty = None,
      verbose = true,
      filtersByContractId = Some(ContractIdFilters(readAsParty = None, filters = filters)),
    )
    val noFilter = EventFormat(
      filtersByParty = Map(),
      filtersForAnyParty = None,
      verbose = true,
      filtersByContractId = None,
    )
    def templateWildcardFilter(includeCreatedEventBlob: Boolean = false) = EventFormat(
      filtersByParty = Map(
        party ->
          CumulativeFilter(
            Set.empty,
            Set.empty,
            Some(TemplateWildcardFilter(includeCreatedEventBlob = includeCreatedEventBlob)),
          )
      ),
      filtersForAnyParty = None,
      verbose = true,
      filtersByContractId = None,
    )
    def templateWildcardPartyWildcardFilter(includeCreatedEventBlob: Boolean = false) =
      EventFormat(
        filtersByParty = Map.empty,
        filtersForAnyParty = Some(
          CumulativeFilter(
            templateFilters = Set.empty,
            interfaceFilters = Set.empty,
            templateWildcardFilter =
              Some(TemplateWildcardFilter(includeCreatedEventBlob = includeCreatedEventBlob)),
          )
        ),
        verbose = true,
        filtersByContractId = None,
      )
    val emptyCumulativeFilters = EventFormat(
      filtersByParty = Map(
        party ->
          CumulativeFilter(
            templateFilters = Set.empty,
            interfaceFilters = Set.empty,
            templateWildcardFilter = None,
          )
      ),
      filtersForAnyParty = None,
      verbose = true,
      filtersByContractId = None,
    )
    val emptyCumulativePartyWildcardFilters = EventFormat(
      filtersByParty = Map.empty,
      filtersForAnyParty = Some(
        CumulativeFilter(
          templateFilters = Set.empty,
          interfaceFilters = Set.empty,
          templateWildcardFilter = None,
        )
      ),
      verbose = true,
      filtersByContractId = None,
    )
  }
}
