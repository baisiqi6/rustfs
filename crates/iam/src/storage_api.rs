// Copyright 2024 RustFS Team
//
// Licensed under the Apache License, Version 2.0 (the "License");
// you may not use this file except in compliance with the License.
// You may obtain a copy of the License at
//
//     http://www.apache.org/licenses/LICENSE-2.0
//
// Unless required by applicable law or agreed to in writing, software
// distributed under the License is distributed on an "AS IS" BASIS,
// WITHOUT WARRANTIES OR CONDITIONS OF ANY KIND, either express or implied.
// See the License for the specific language governing permissions and
// limitations under the License.

pub(crate) fn is_unreadable_bucket_tags(error: &crate::error::Error) -> bool {
    let crate::error::Error::Io(error) = error else {
        return false;
    };
    let Some(storage_error) = error.get_ref().and_then(|inner| inner.downcast_ref::<IamStorageError>()) else {
        return false;
    };
    rustfs_ecstore::api::bucket::metadata::unreadable_config_refusal(storage_error)
        .is_some_and(|failure| failure.config_file == rustfs_ecstore::api::bucket::metadata::BUCKET_TAGGING_CONFIG)
}

#[cfg(test)]
pub(crate) use rustfs_ecstore::api::bucket::metadata::UnreadableBucketConfig;

pub(crate) use rustfs_ecstore::api::error::StorageError as IamStorageError;
use rustfs_storage_api as storage_contracts;

pub(crate) mod crate_boundary {
    pub(crate) use super::IamStorageError;
    pub(crate) use rustfs_ecstore::api::config::RUSTFS_CONFIG_PREFIX as IAM_CONFIG_ROOT_PREFIX;
    pub(crate) use rustfs_ecstore::api::config::com::{
        delete_config as delete_iam_config, read_config_no_lock as read_iam_config_no_lock,
        read_config_with_metadata as read_iam_config_with_metadata, save_config as save_iam_config,
        save_config_with_opts as save_iam_config_with_opts,
    };
    pub(crate) use rustfs_ecstore::api::error::{
        Error as IamEcstoreError, classify_system_path_failure_reason as classify_iam_system_path_failure_reason,
    };
    pub(crate) use rustfs_ecstore::api::notification::NotificationPeerErr as IamEcstoreNotificationPeerErr;
    pub(crate) use rustfs_ecstore::api::runtime::first_cluster_node_is_local as is_iam_first_cluster_node_local;
    pub(crate) use rustfs_ecstore::api::storage::ECStore as IamStore;
}

pub(crate) mod object_store {
    pub(crate) use super::storage_contracts::{
        HTTPPreconditions, ListOperations, NamespaceLocking, ObjectInfoOrErr, ObjectOperations,
    };
    pub(crate) use rustfs_ecstore::api::config::com::{
        read_config_limited_preserve_empty_with_metadata_opts, read_config_preserve_empty_with_metadata_opts,
    };
    pub(crate) use rustfs_ecstore::api::object::WriteCommitGuard;
    pub(crate) use rustfs_ecstore::api::set_disk::get_lock_acquire_timeout;
}

pub(crate) mod runtime {
    pub(crate) use rustfs_ecstore::api::notification::get_global_notification_sys as notification_sys;
}
