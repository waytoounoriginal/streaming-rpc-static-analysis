#ifndef REPRO_FIXED_CACHING_INTERCEPTOR_H
#define REPRO_FIXED_CACHING_INTERCEPTOR_H

#include <grpcpp/support/client_interceptor.h>

#include <iostream>
#include <map>
#include <memory>
#include <mutex>
#include <string>
#include <utility>

#include "absl/log/check.h"
#include "keyvaluestore.grpc.pb.h"

// Corrected version of CachingInterceptor that remedies the protocol, error
// handling, cancellation, and synchronization defects in
// examples/cpp/interceptors/caching_interceptor.h:
//  1. Checks boolean return values of stream_->Write() and stream_->Read().
//  2. Only inserts {requested_key, response_} into cached_map_ on success.
//  3. Fails the hijacked recv/send message instead of synthesizing an empty
//     response on upstream stream failure.
//  4. Always finalizes the backing stream via stream_->Finish() before
//     propagating status to PRE_RECV_STATUS.
//  5. Synchronizes all shared state under mu_ and serializes all backing
//     stream_ calls under stream_mu_ (lock order: stream_mu_ -> mu_; neither
//     mutex is ever held across Hijack()/Proceed()/TryCancel()).
//  6. Distinguishes eager ClientBidiReactor::StartCall() finish_ops_ (where
//     Hijack() re-enters with PRE_RECV_INITIAL_METADATA) from synchronous
//     ClientReaderWriter::Finish() without WritesDone() (where Hijack()
//     re-enters without PRE_RECV_INITIAL_METADATA).
//  7. Handles PRE_SEND_CANCEL by cancelling context_, finalizing stream_, and
//     flushing any deferred PRE_RECV_STATUS so ClientBidiReactor completes
//     OnDone() cleanly without hanging.
class FixedCachingInterceptor : public grpc::experimental::Interceptor {
 public:
  explicit FixedCachingInterceptor(
      grpc::experimental::ClientRpcInfo* /*info*/) {}

  void Intercept(
      ::grpc::experimental::InterceptorBatchMethods* methods) override {
    if (methods->QueryInterceptionHookPoint(
            grpc::experimental::InterceptionHookPoints::PRE_SEND_CANCEL)) {
      context_.TryCancel();
      bool has_stream = false;
      bool already_finished = false;
      {
        std::lock_guard<std::mutex> lock(mu_);
        cancelled_ = true;
        stream_failed_ = true;
        last_read_failed_ = true;
        has_stream = (stream_ != nullptr);
        already_finished = finished_;
        if (!has_stream && !already_finished) {
          finished_ = true;
          status_ = grpc::Status::CANCELLED;
        }
      }
      if (has_stream && !already_finished) {
        FinalizeBackingStream(/*need_writes_done=*/false);
      }
      FlushDeferredRecvStatus();
      return;
    }

    {
      std::lock_guard<std::mutex> lock(mu_);
      if (awaiting_hijack_reentry_) {
        awaiting_hijack_reentry_ = false;
        if (methods->QueryInterceptionHookPoint(
                grpc::experimental::InterceptionHookPoints::
                    PRE_RECV_INITIAL_METADATA)) {
          // Callback reactors (ClientCallbackReaderWriterImpl::StartCall)
          // bundle SendInitialMetadata + RecvInitialMetadata in start_ops_,
          // so Hijack() re-enters with PRE_RECV_INITIAL_METADATA and
          // StartCall() eagerly submits finish_ops_ (PRE_RECV_STATUS).
          // Sync ClientReaderWriter only sends SendInitialMetadata in its
          // constructor, so Hijack() re-enters without PRE_RECV_INITIAL_METADATA.
          is_callback_reactor_ = true;
        }
      }
    }

    bool hijack = false;
    bool defer_proceed = false;

    if (methods->QueryInterceptionHookPoint(
            grpc::experimental::InterceptionHookPoints::
                PRE_SEND_INITIAL_METADATA)) {
      hijack = true;
      bool already_cancelled = false;
      {
        std::lock_guard<std::mutex> lock(mu_);
        already_cancelled = cancelled_;
      }
      if (!already_cancelled) {
        auto stub = keyvaluestore::KeyValueStore::NewStub(
            methods->GetInterceptedChannel());
        auto stream = stub->GetValues(&context_);
        bool raced_cancel = false;
        {
          std::lock_guard<std::mutex> lock(mu_);
          stub_ = std::move(stub);
          stream_ = std::move(stream);
          raced_cancel = cancelled_;
          if (!stream_ && !finished_) {
            stream_failed_ = true;
            finished_ = true;
            status_ = cancelled_
                          ? grpc::Status::CANCELLED
                          : grpc::Status(grpc::StatusCode::INTERNAL,
                                         "failed to open backing stream");
          }
        }
        if (raced_cancel) {
          context_.TryCancel();
          FinalizeBackingStream(/*need_writes_done=*/false);
        }
      }
    }

    if (methods->QueryInterceptionHookPoint(
            grpc::experimental::InterceptionHookPoints::PRE_SEND_MESSAGE)) {
      std::string requested_key;
      const keyvaluestore::Request* req_msg =
          static_cast<const keyvaluestore::Request*>(methods->GetSendMessage());
      if (req_msg != nullptr) {
        requested_key = req_msg->key();
      } else {
        keyvaluestore::Request deserialized;
        auto* buffer = methods->GetSerializedSendMessage();
        auto copied_buffer = *buffer;
        CHECK(grpc::SerializationTraits<keyvaluestore::Request>::Deserialize(
                  &copied_buffer, &deserialized)
                  .ok());
        requested_key = deserialized.key();
      }

      bool fail_send = false;
      bool cache_hit = false;
      {
        std::lock_guard<std::mutex> lock(mu_);
        if (stream_failed_ || finished_ || cancelled_) {
          last_read_failed_ = true;
          fail_send = true;
        } else {
          auto search = cached_map_.find(requested_key);
          if (search != cached_map_.end()) {
            response_ = search->second;
            last_read_failed_ = false;
            cache_hit = true;
          }
        }
      }

      if (fail_send) {
        methods->FailHijackedSendMessage();
      } else if (cache_hit) {
        std::cout << "[FIXED] " << requested_key << " found in map"
                  << std::endl;
      } else {
        std::cout << "[FIXED] " << requested_key << " not found in cache"
                  << std::endl;
        std::lock_guard<std::mutex> stream_lock(stream_mu_);
        bool abort_miss = false;
        {
          std::lock_guard<std::mutex> lock(mu_);
          if (stream_failed_ || finished_ || cancelled_ || !stream_) {
            last_read_failed_ = true;
            abort_miss = true;
          }
        }
        if (abort_miss) {
          methods->FailHijackedSendMessage();
        } else {
          keyvaluestore::Request req;
          req.set_key(requested_key);
          keyvaluestore::Response resp;
          bool w_ok = stream_->Write(req);
          bool r_ok = w_ok && stream_->Read(&resp);
          if (!w_ok || !r_ok) {
            {
              std::lock_guard<std::mutex> lock(mu_);
              last_read_failed_ = true;
              stream_failed_ = true;
            }
            FinalizeBackingStreamLocked(/*need_writes_done=*/false);
            // Do NOT insert failed lookup into cached_map_!
          } else {
            std::lock_guard<std::mutex> lock(mu_);
            response_ = resp.value();
            last_read_failed_ = false;
            cached_map_.insert({requested_key, response_});
          }
        }
      }
    }

    if (methods->QueryInterceptionHookPoint(
            grpc::experimental::InterceptionHookPoints::PRE_SEND_CLOSE)) {
      {
        std::lock_guard<std::mutex> lock(mu_);
        saw_pre_send_close_ = true;
      }
      std::lock_guard<std::mutex> stream_lock(stream_mu_);
      bool do_writes_done = false;
      {
        std::lock_guard<std::mutex> lock(mu_);
        do_writes_done =
            !finished_ && !writes_done_ && !cancelled_ && (stream_ != nullptr);
      }
      if (do_writes_done) {
        stream_->WritesDone();
        std::lock_guard<std::mutex> lock(mu_);
        writes_done_ = true;
      }
      // If a callback reactor posted PRE_RECV_STATUS before PRE_SEND_CLOSE,
      // finalize the stream now so FlushDeferredRecvStatus() can release it.
      bool need_finalize = false;
      {
        std::lock_guard<std::mutex> lock(mu_);
        need_finalize =
            !finished_ && (pending_recv_status_methods_ != nullptr);
      }
      if (need_finalize) {
        FinalizeBackingStreamLocked(/*need_writes_done=*/false);
      }
    }

    if (methods->QueryInterceptionHookPoint(
            grpc::experimental::InterceptionHookPoints::PRE_RECV_MESSAGE)) {
      bool fail_recv = false;
      std::string val;
      {
        std::lock_guard<std::mutex> lock(mu_);
        fail_recv = last_read_failed_ || stream_failed_ || cancelled_;
        if (!fail_recv) {
          val = response_;
        }
      }
      if (fail_recv) {
        methods->FailHijackedRecvMessage();
      } else {
        keyvaluestore::Response* resp =
            static_cast<keyvaluestore::Response*>(methods->GetRecvMessage());
        resp->set_value(val);
      }
    }

    if (methods->QueryInterceptionHookPoint(
            grpc::experimental::InterceptionHookPoints::PRE_RECV_STATUS)) {
      bool should_defer = false;
      bool already_finished = false;
      bool need_writes_done = false;
      {
        std::lock_guard<std::mutex> lock(mu_);
        should_defer = is_callback_reactor_ && !finished_ &&
                       !saw_pre_send_close_ && !cancelled_;
        if (should_defer) {
          // Callback ClientBidiReactor::StartCall() posts finish_ops_
          // (PRE_RECV_STATUS) eagerly before StartWritesDone/PRE_SEND_CLOSE.
          // Defer completing PRE_RECV_STATUS until backing stream finishes.
          pending_recv_status_methods_ = methods;
          defer_proceed = true;
        } else {
          already_finished = finished_;
          need_writes_done = !cancelled_;
        }
      }
      if (!should_defer) {
        if (!already_finished) {
          FinalizeBackingStream(need_writes_done);
        }
        PopulateRecvStatus(methods);
      }
    }

    if (hijack) {
      {
        std::lock_guard<std::mutex> lock(mu_);
        awaiting_hijack_reentry_ = true;
      }
      methods->Hijack();
      {
        std::lock_guard<std::mutex> lock(mu_);
        awaiting_hijack_reentry_ = false;
      }
      return;
    }

    if (!defer_proceed) {
      // Flush any deferred PRE_RECV_STATUS BEFORE calling methods->Proceed()
      // so `this` remains alive (the current batch holds a call ref until
      // Proceed() completes).
      FlushDeferredRecvStatus();
      methods->Proceed();
    }
  }

 private:
  void FinalizeBackingStream(bool need_writes_done) {
    std::lock_guard<std::mutex> stream_lock(stream_mu_);
    FinalizeBackingStreamLocked(need_writes_done);
  }

  // Must be called with stream_mu_ held and mu_ NOT held.
  void FinalizeBackingStreamLocked(bool need_writes_done) {
    bool do_writes_done = false;
    {
      std::lock_guard<std::mutex> lock(mu_);
      if (finished_) {
        return;
      }
      if (!stream_) {
        stream_failed_ = true;
        finished_ = true;
        status_ = cancelled_
                      ? grpc::Status::CANCELLED
                      : grpc::Status(grpc::StatusCode::INTERNAL,
                                     "missing backing stream");
        return;
      }
      do_writes_done = need_writes_done && !writes_done_ && !cancelled_;
    }
    if (do_writes_done) {
      stream_->WritesDone();
      std::lock_guard<std::mutex> lock(mu_);
      writes_done_ = true;
    }
    grpc::Status s = stream_->Finish();
    {
      std::lock_guard<std::mutex> lock(mu_);
      if (!finished_) {
        status_ = s;
        finished_ = true;
      }
    }
  }

  void PopulateRecvStatus(
      ::grpc::experimental::InterceptorBatchMethods* methods) {
    auto* status = methods->GetRecvStatus();
    if (status != nullptr) {
      std::lock_guard<std::mutex> lock(mu_);
      *status = status_;
    }
  }

  void FlushDeferredRecvStatus() {
    ::grpc::experimental::InterceptorBatchMethods* deferred = nullptr;
    {
      std::lock_guard<std::mutex> lock(mu_);
      if (finished_ && pending_recv_status_methods_ != nullptr) {
        deferred = pending_recv_status_methods_;
        pending_recv_status_methods_ = nullptr;
      }
    }
    if (deferred != nullptr) {
      PopulateRecvStatus(deferred);
      deferred->Proceed();
    }
  }

  grpc::ClientContext context_;
  std::unique_ptr<keyvaluestore::KeyValueStore::Stub> stub_;
  std::unique_ptr<
      grpc::ClientReaderWriter<keyvaluestore::Request, keyvaluestore::Response>>
      stream_;

  // Lock ordering when both are held: stream_mu_ before mu_.
  // Neither mutex is ever held across Hijack(), Proceed(), or TryCancel().
  std::mutex stream_mu_;
  std::mutex mu_;
  std::map<std::string, std::string> cached_map_;
  std::string response_;
  grpc::Status status_ = grpc::Status::OK;
  bool writes_done_ = false;
  bool finished_ = false;
  bool stream_failed_ = false;
  bool last_read_failed_ = false;
  bool saw_pre_send_close_ = false;
  bool cancelled_ = false;
  bool is_callback_reactor_ = false;
  bool awaiting_hijack_reentry_ = false;
  ::grpc::experimental::InterceptorBatchMethods* pending_recv_status_methods_ =
      nullptr;
};

class FixedCachingInterceptorFactory
    : public grpc::experimental::ClientInterceptorFactoryInterface {
 public:
  grpc::experimental::Interceptor* CreateClientInterceptor(
      grpc::experimental::ClientRpcInfo* /*info*/) override {
    return new FixedCachingInterceptor(nullptr);
  }
};

#endif  // REPRO_FIXED_CACHING_INTERCEPTOR_H
