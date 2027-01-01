package io.github.ykisana.olly.integration.web;

import java.util.List;

record UpdateWebhookRequest(
    String url, String description, List<String> eventTypes, Boolean enabled) {}
