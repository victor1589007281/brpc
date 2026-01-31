// Licensed to the Apache Software Foundation (ASF) under one
// or more contributor license agreements.  See the NOTICE file
// distributed with this work for additional information
// regarding copyright ownership.  The ASF licenses this file
// to you under the Apache License, Version 2.0 (the
// "License"); you may not use this file except in compliance
// with the License.  You may obtain a copy of the License at
//
//   http://www.apache.org/licenses/LICENSE-2.0
//
// Unless required by applicable law or agreed to in writing,
// software distributed under the License is distributed on an
// "AS IS" BASIS, WITHOUT WARRANTIES OR CONDITIONS OF ANY
// KIND, either express or implied.  See the License for the
// specific language governing permissions and limitations
// under the License.

// Package errno defines error codes for brpc
package errno

import "fmt"

// Error codes for brpc, compatible with C++ brpc
const (
	OK                    = 0
	ENOSERVICE            = 1001
	ENOMETHOD             = 1002
	EREQUEST              = 1003
	ERPCAUTH              = 1004
	ETOOMANYFAILS         = 1005
	EPCHANFINISH          = 1006
	EBACKUPREQUEST        = 1007
	ERPCTIMEDOUT          = 1008
	EFAILEDSOCKET         = 1009
	EHTTP                 = 1010
	EOVERCROWDED          = 1011
	ERTMPPUBLISHFAILED    = 1012
	ERTMPCREATESTREAM     = 1013
	EEOF                  = 1014
	EUNUSED               = 1015
	ESSL                  = 1016
	EH2RUNOUTSTREAMS      = 1017
	EREJECT               = 1018
	EINTERNAL             = 2001
	ERESPONSE             = 2002
	ELOGOFF               = 2003
	ELIMIT                = 2004
	ECLOSE                = 2005
	EITP                  = 2006
	EREDIS                = 2007
	EREMOTE               = 2008
	ECIRCUITBREAKER       = 2009
	ENAMING               = 2010
	ELOADBALANCER         = 2011
	ERETRY                = 2012
	ENOLOADBALANCER       = 2013
	EDNS                  = 2014
	EREQUESTCANCELED      = 2015
	EDEADLINEEXCEEDED     = 2016
	ERESOURCEUNAVAILABLE  = 2017
	ESERVICEUNAVAILABLE   = 2018
	EINVALIDARGUMENT      = 2019
	EALREADYEXISTS        = 2020
	EPERMISSIONDENIED     = 2021
	EUNAUTHENTICATED      = 2022
	EUNIMPLEMENTED        = 2023
	EABORTED              = 2024
	EOUTOFRANGE           = 2025
	EDATALOSS             = 2026
	EUNKNOWN              = 2027
)

// Error represents a brpc error
type Error struct {
	Code    int
	Message string
}

// Error implements error interface
func (e *Error) Error() string {
	return fmt.Sprintf("[brpc error %d] %s", e.Code, e.Message)
}

// New creates a new Error with given code and message
func New(code int, message string) *Error {
	return &Error{Code: code, Message: message}
}

// Newf creates a new Error with given code and formatted message
func Newf(code int, format string, args ...interface{}) *Error {
	return &Error{Code: code, Message: fmt.Sprintf(format, args...)}
}

// ErrorName returns the name of the error code
func ErrorName(code int) string {
	switch code {
	case OK:
		return "OK"
	case ENOSERVICE:
		return "ENOSERVICE"
	case ENOMETHOD:
		return "ENOMETHOD"
	case EREQUEST:
		return "EREQUEST"
	case ERPCAUTH:
		return "ERPCAUTH"
	case ETOOMANYFAILS:
		return "ETOOMANYFAILS"
	case EPCHANFINISH:
		return "EPCHANFINISH"
	case EBACKUPREQUEST:
		return "EBACKUPREQUEST"
	case ERPCTIMEDOUT:
		return "ERPCTIMEDOUT"
	case EFAILEDSOCKET:
		return "EFAILEDSOCKET"
	case EHTTP:
		return "EHTTP"
	case EOVERCROWDED:
		return "EOVERCROWDED"
	case EEOF:
		return "EEOF"
	case ESSL:
		return "ESSL"
	case EH2RUNOUTSTREAMS:
		return "EH2RUNOUTSTREAMS"
	case EREJECT:
		return "EREJECT"
	case EINTERNAL:
		return "EINTERNAL"
	case ERESPONSE:
		return "ERESPONSE"
	case ELOGOFF:
		return "ELOGOFF"
	case ELIMIT:
		return "ELIMIT"
	case ECLOSE:
		return "ECLOSE"
	case EREDIS:
		return "EREDIS"
	case EREMOTE:
		return "EREMOTE"
	case ECIRCUITBREAKER:
		return "ECIRCUITBREAKER"
	case ENAMING:
		return "ENAMING"
	case ELOADBALANCER:
		return "ELOADBALANCER"
	case ERETRY:
		return "ERETRY"
	case ENOLOADBALANCER:
		return "ENOLOADBALANCER"
	case EDNS:
		return "EDNS"
	case EREQUESTCANCELED:
		return "EREQUESTCANCELED"
	case EDEADLINEEXCEEDED:
		return "EDEADLINEEXCEEDED"
	default:
		return "EUNKNOWN"
	}
}

// IsRetryable returns true if the error code indicates a retryable error
func IsRetryable(code int) bool {
	switch code {
	case EFAILEDSOCKET, EEOF, ERPCTIMEDOUT, EOVERCROWDED, ELOGOFF, ECIRCUITBREAKER:
		return true
	default:
		return false
	}
}
