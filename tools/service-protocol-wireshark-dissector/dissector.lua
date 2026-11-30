-- Copyright (c) 2023 -  Restate Software, Inc., Restate GmbH.
-- All rights reserved.
--
-- Use of this software is governed by the Business Source License
-- included in the LICENSE file.
--
-- As of the Change Date specified in that file, in accordance with
-- the Business Source License, use of this software will be governed
-- by the Apache License, Version 2.0.

-- Require the decoder library
local decoder = require "restate_service_protocol_decoder"

-- Declare our protocol
local p_service_protocol = Proto("restate_service_protocol", "Restate Service Endpoint Protocol");

-- Define the fields
local f_ty = ProtoField.uint16("restate_service_protocol.message_type", "Message Type", base.HEX)
local f_requires_ack = ProtoField.bool("restate_service_protocol.requested_ack", "REQUESTED_ACK", base.NONE, {
    "Requested ack",
    "Ack not requested"
})
local f_len = ProtoField.uint16("restate_service_protocol.length", "Length", base.DEC)
local f_message = ProtoField.string("restate_service_protocol.message", "Message", base.UNICODE)
local f_start_message_retry_count_since_last_stored_entry = ProtoField.uint32("restate_service_protocol.start_message.retry_count_since_last_stored_entry", "Retry count since last stored entry", base.DEC)
local f_start_message_duration_since_last_stored_entry = ProtoField.string("restate_service_protocol.start_message.duration_since_last_stored_entry", "Duration since last stored entry", base.UNICODE)

p_service_protocol.fields = {
    f_ty,
    f_completed,
    f_requires_ack,
    f_len,
    f_message,
    f_start_message_retry_count_since_last_stored_entry,
    f_start_message_duration_since_last_stored_entry
}

-- create a function to dissect it
function p_service_protocol.dissector(buf, pkt, tree)
    --- Invoke rust code to decode frames
    local decode_result = decoder.decode_packages(buf():raw())

    --- One subtree per table result
    for i,msg in ipairs(decode_result) do
        -- Now we can create the subtree
        local subtree = tree:add(p_service_protocol, buf(), "Restate Service Protocol")

        -- Headers (remove them while querying)
        subtree:add(f_ty, buf(0,2), msg.ty, "Message type: " .. msg.ty_name)
        subtree:add(f_len, buf(4,4), msg.len)
        if msg.protocol_version ~= nil then
            subtree:add(f_protocol_version, msg.protocol_version)
        end
        if msg.requires_ack ~= nil then
            subtree:add(f_requires_ack, msg.requires_ack)
        end

        -- Message debug view
        subtree:add(f_message, buf(8), msg.message, msg.message)

        -- Specific messages fields
        if msg.start_message_retry_count_since_last_stored_entry ~= nil then
            subtree:add(f_start_message_retry_count_since_last_stored_entry, msg.start_message_retry_count_since_last_stored_entry)
        end
        if msg.start_message_duration_since_last_stored_entry ~= nil then
            subtree:add(f_start_message_duration_since_last_stored_entry, msg.start_message_duration_since_last_stored_entry)
        end
    end
end

-- Retrieve the media type table (inspired to gRPC dissector code)
-- https://github.com/wireshark/wireshark/blob/master/epan/dissectors/packet-grpc.c
local media_types = DissectorTable.get("media_type")
local streaming_media_types = DissectorTable.get("streaming_content_type")

media_types:add("application/vnd.restate.invocation.v1", p_service_protocol)
streaming_media_types:add("application/vnd.restate.invocation.v1", p_service_protocol)
media_types:add("application/vnd.restate.invocation.v2", p_service_protocol)
streaming_media_types:add("application/vnd.restate.invocation.v2", p_service_protocol)
media_types:add("application/vnd.restate.invocation.v3", p_service_protocol)
streaming_media_types:add("application/vnd.restate.invocation.v3", p_service_protocol)
media_types:add("application/vnd.restate.invocation.v4", p_service_protocol)
streaming_media_types:add("application/vnd.restate.invocation.v4", p_service_protocol)
media_types:add("application/vnd.restate.invocation.v5", p_service_protocol)
streaming_media_types:add("application/vnd.restate.invocation.v5", p_service_protocol)
media_types:add("application/vnd.restate.invocation.v6", p_service_protocol)
streaming_media_types:add("application/vnd.restate.invocation.v6", p_service_protocol)
media_types:add("application/vnd.restate.invocation.v7", p_service_protocol)
streaming_media_types:add("application/vnd.restate.invocation.v7", p_service_protocol)
media_types:add("application/vnd.restate.invocation.v8", p_service_protocol)
streaming_media_types:add("application/vnd.restate.invocation.v8", p_service_protocol)

-- Explicit recovery protocol (session objects): a protocol family of its own,
-- with its own message types, so it gets its own Wireshark protocol and fields.
local p_explicit_recovery = Proto("restate_explicit_recovery", "Restate Explicit Recovery Protocol");

local er = "restate_explicit_recovery."
local er_fields = {
    ty = ProtoField.uint16(er .. "message_type", "Message Type", base.HEX),
    len = ProtoField.uint32(er .. "length", "Length", base.DEC),
    direction = ProtoField.string(er .. "direction", "Direction"),
    message = ProtoField.string(er .. "message", "Message"),
    error = ProtoField.string(er .. "decode_error", "Decode error"),
    result_id = ProtoField.uint32(er .. "result_id", "Result id", base.DEC),
    action_name = ProtoField.string(er .. "action_name", "Action name"),
    start_debug_id = ProtoField.string(er .. "start.debug_id", "Invocation id"),
    start_attempt = ProtoField.uint32(er .. "start.attempt", "Attempt", base.DEC),
    start_next_result_id = ProtoField.uint32(er .. "start.next_result_id", "Next result id", base.DEC),
    start_cancelled = ProtoField.bool(er .. "start.cancelled", "Cancelled"),
    start_state_entries = ProtoField.uint32(er .. "start.state_entries", "State entries", base.DEC),
    shutdown_processed_notifications = ProtoField.uint32(er .. "shutdown.processed_notifications", "Processed notifications", base.DEC),
    error_code = ProtoField.uint32(er .. "error.code", "Error code", base.DEC),
    error_message = ProtoField.string(er .. "error.message", "Error message"),
    error_related_result_id = ProtoField.uint32(er .. "error.related_result_id", "Related result id", base.DEC),
    call_target = ProtoField.string(er .. "call.target", "Call target"),
    call_invocation_id_result_id = ProtoField.uint32(er .. "call.invocation_id_result_id", "Invocation id result id", base.DEC),
    signal = ProtoField.string(er .. "signal", "Signal"),
}
-- Order of the optional fields in the tree; the keys match the Rust decoder's.
local er_optional = {
    "result_id", "action_name",
    "start_debug_id", "start_attempt", "start_next_result_id", "start_cancelled", "start_state_entries",
    "shutdown_processed_notifications",
    "error_code", "error_message", "error_related_result_id",
    "call_target", "call_invocation_id_result_id",
    "signal",
}

local er_field_list = {}
for _, f in pairs(er_fields) do
    table.insert(er_field_list, f)
end
p_explicit_recovery.fields = er_field_list

function p_explicit_recovery.dissector(buf, pkt, tree)
    local decode_result = decoder.decode_explicit_recovery_packages(buf():raw())
    if #decode_result == 0 then
        return
    end

    pkt.cols.protocol:set("RESTATE-ER")
    local names = {}

    for _, msg in ipairs(decode_result) do
        -- The frame of this message, clamped to what's in the buffer.
        local frame_len = math.min(8 + msg.len, buf:len() - msg.offset)
        local frame = buf(msg.offset, frame_len)
        local subtree = tree:add(p_explicit_recovery, frame, "Restate Explicit Recovery: " .. msg.ty_name)
        table.insert(names, msg.ty_name:match("^[^(]+"))

        subtree:add(er_fields.ty, buf(msg.offset, 2), msg.ty, "Message type: " .. msg.ty_name)
        subtree:add(er_fields.len, buf(msg.offset + 4, 4), msg.len)
        if msg.direction ~= nil then
            subtree:add(er_fields.direction, msg.direction)
        end

        if msg.error ~= nil then
            subtree:add(er_fields.error, frame, msg.error):add_expert_info(PI_MALFORMED, PI_ERROR, msg.error)
        end

        for _, key in ipairs(er_optional) do
            if msg[key] ~= nil then
                subtree:add(er_fields[key], msg[key])
            end
        end

        if msg.message ~= nil and frame_len > 8 then
            subtree:add(er_fields.message, buf(msg.offset + 8, frame_len - 8), msg.message)
        elseif msg.message ~= nil then
            subtree:add(er_fields.message, msg.message)
        end
    end

    pkt.cols.info:append(" [" .. table.concat(names, ", ") .. "]")
end

media_types:add("application/vnd.restate.invocation.explicitrecovery.v1", p_explicit_recovery)
streaming_media_types:add("application/vnd.restate.invocation.explicitrecovery.v1", p_explicit_recovery)
